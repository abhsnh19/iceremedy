//! Rust side of sequence 2. Usage: seq2 <append|read> <table>
use std::{collections::HashMap, sync::Arc};

use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::DataType;
use futures::TryStreamExt;
use iceberg::expr::{Predicate, Reference};
use iceberg::spec::Datum;
use iceberg::table::Table;
use iceberg::transaction::{ApplyTransactionAction, Transaction};
use iceberg::writer::base_writer::data_file_writer::DataFileWriterBuilder;
use iceberg::writer::file_writer::ParquetWriterBuilder;
use iceberg::writer::file_writer::location_generator::{DefaultFileNameGenerator, DefaultLocationGenerator};
use iceberg::writer::file_writer::rolling_writer::RollingFileWriterBuilder;
use iceberg::writer::{IcebergWriter, IcebergWriterBuilder};
use iceberg::{Catalog, CatalogBuilder, TableIdent};
use iceberg_catalog_rest::RestCatalogBuilder;
use iceberg_storage_opendal::OpenDalStorageFactory;
use parquet::file::properties::WriterProperties;
use serde_json::{Value, json};

type Result<T> = std::result::Result<T, Box<dyn std::error::Error>>;

const COLUMNS: [&str; 9] = ["id", "qty", "ratio", "amount", "title", "d", "gone", "tier", "score"];
const SINGLE: [&str; 7] = ["qty", "ratio", "amount", "title", "gone", "tier", "score"];

/// Same filters as queries.py.
fn queries() -> Vec<(&'static str, Predicate)> {
    let col = |name: &str| Reference::new(name);
    vec![
        ("default_eq", col("tier").equal_to(Datum::string("bronze"))),
        ("default_neq", col("tier").not_equal_to(Datum::string("bronze"))),
        ("default_is_null", col("tier").is_null()),
        ("default_long_eq", col("score").equal_to(Datum::long(7))),
        ("default_long_gt", col("score").greater_than(Datum::long(50))),
        ("promoted_int_gt", col("qty").greater_than(Datum::long(900))),
        ("promoted_float_lt", col("ratio").less_than(Datum::double(10.0))),
        ("renamed_eq", col("title").equal_to(Datum::string("n42"))),
        ("readded_is_null", col("gone").is_null()),
        ("readded_not_null", col("gone").is_not_null()),
    ]
}

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let (step, name) = (args[1].as_str(), args[2].as_str());
    let catalog = RestCatalogBuilder::default()
        .with_storage_factory(Arc::new(OpenDalStorageFactory::Fs))
        .load("rest", HashMap::from([("uri".to_string(), "http://rest:8181".to_string())]))
        .await?;
    let table = catalog.load_table(&TableIdent::from_strs(["demo", name])?).await?;

    match step {
        "append" => {
            let iceberg_schema = table.metadata().current_schema().clone();
            let arrow_schema: arrow_schema::Schema = iceberg_schema.as_ref().try_into()?;
            let ids = || 1000..1500i64;
            let text = |v: Vec<String>| Arc::new(StringArray::from(v)) as ArrayRef;
            let long = |v: Vec<i64>| Arc::new(Int64Array::from(v)) as ArrayRef;
            // Build every column as int64 or text, then cast to the table's type.
            let columns = arrow_schema
                .fields()
                .iter()
                .map(|field| {
                    let values = match field.name().as_str() {
                        "id" | "qty" => long(ids().collect()),
                        "ratio" => text(ids().map(|i| (i as f64 / 2.0).to_string()).collect()),
                        "amount" => text(ids().map(|i| format!("{i}.25")).collect()),
                        "title" => text(ids().map(|i| format!("n{i}")).collect()),
                        "d" => text(ids().map(|i| format!("2026-01-{:02}", i % 30 + 1)).collect()),
                        "gone" => text(vec!["new".to_string(); 500]),
                        "tier" => text(vec!["gold".to_string(); 500]),
                        "score" => long(vec![100; 500]),
                        other => panic!("unexpected column {other}"),
                    };
                    arrow_cast::cast(&values, field.data_type())
                })
                .collect::<std::result::Result<Vec<_>, _>>()?;
            let batch = RecordBatch::try_new(Arc::new(arrow_schema), columns)?;

            let parquet = ParquetWriterBuilder::new(WriterProperties::default(), iceberg_schema);
            let rolling = RollingFileWriterBuilder::new_with_default_file_size(
                parquet,
                table.file_io().clone(),
                DefaultLocationGenerator::new(table.metadata())?,
                DefaultFileNameGenerator::new("rust".to_string(), None, iceberg::spec::DataFileFormat::Parquet),
            );
            let mut writer = DataFileWriterBuilder::new(rolling).build(None).await?;
            writer.write(batch).await?;
            let files = writer.close().await?;
            let tx = Transaction::new(&table);
            let tx = tx.fast_append().add_data_files(files).apply(tx)?;
            tx.commit(&catalog).await?;
        }
        "read" => {
            let full = attempt(read(&table, &COLUMNS, None).await);
            let mut single = serde_json::Map::new();
            for column in SINGLE {
                single.insert(column.into(), attempt(read(&table, &["id", column], None).await));
            }
            let mut filters = serde_json::Map::new();
            for (query, predicate) in queries() {
                let rows = read(&table, &["id"], Some(predicate)).await;
                let ids = rows.map(|r| r.into_iter().map(|row| row[0].clone()).collect());
                filters.insert(query.into(), attempt(ids));
            }
            let out = json!({ "full": full, "single": single, "filters": filters });
            std::fs::write(format!("/out/{name}.rust.json"), out.to_string())?;
        }
        other => return Err(format!("unknown step {other}").into()),
    }
    Ok(())
}

fn attempt(result: Result<Vec<Value>>) -> Value {
    match result {
        Ok(rows) => Value::Array(rows),
        Err(e) => json!({ "error": e.to_string() }),
    }
}

/// Reads rows with every value rendered as text, so verify2.py can parse them.
async fn read(table: &Table, columns: &[&str], filter: Option<Predicate>) -> Result<Vec<Value>> {
    let mut scan = table.scan().select(columns.iter().copied());
    if let Some(predicate) = filter {
        scan = scan.with_filter(predicate);
    }
    let batches: Vec<RecordBatch> = scan.build()?.to_arrow().await?.try_collect().await?;
    let mut rows = Vec::new();
    for batch in batches {
        let cols = batch
            .columns()
            .iter()
            .map(|c| arrow_cast::cast(c, &DataType::Utf8))
            .collect::<std::result::Result<Vec<_>, _>>()?;
        for i in 0..batch.num_rows() {
            rows.push(Value::Array(
                cols.iter()
                    .map(|c| {
                        let text = c.as_any().downcast_ref::<StringArray>().unwrap();
                        if text.is_null(i) { Value::Null } else { json!(text.value(i)) }
                    })
                    .collect(),
            ));
        }
    }
    Ok(rows)
}
