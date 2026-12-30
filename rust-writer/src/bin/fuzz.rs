//! Rust side of the fuzzer. Usage: fuzz append <table> <rows.json> | fuzz read <table> <spec.json> <out.json>
use std::{collections::HashMap, sync::Arc};

use arrow_array::{Array, ArrayRef, RecordBatch, StringArray};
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

#[tokio::main]
async fn main() -> Result<()> {
    let args: Vec<String> = std::env::args().collect();
    let (step, name) = (args[1].as_str(), args[2].as_str());
    let input: Value = serde_json::from_str(&std::fs::read_to_string(&args[3])?)?;
    let catalog = RestCatalogBuilder::default()
        .with_storage_factory(Arc::new(OpenDalStorageFactory::Fs))
        .load("rest", HashMap::from([("uri".to_string(), "http://rest:8181".to_string())]))
        .await?;
    let table = catalog.load_table(&TableIdent::from_strs(["fuzz", name])?).await?;

    match step {
        "append" => {
            let rows = input.as_array().ok_or("rows must be an array")?;
            let iceberg_schema = table.metadata().current_schema().clone();
            let arrow_schema: arrow_schema::Schema = iceberg_schema.as_ref().try_into()?;
            let columns = arrow_schema
                .fields()
                .iter()
                .map(|field| {
                    let text: StringArray = rows.iter().map(|r| r[field.name()].as_str()).collect();
                    arrow_cast::cast(&(Arc::new(text) as ArrayRef), field.data_type())
                })
                .collect::<std::result::Result<Vec<_>, _>>()?;
            let batch = RecordBatch::try_new(Arc::new(arrow_schema), columns)?;
            let parquet = ParquetWriterBuilder::new(WriterProperties::default(), iceberg_schema);
            let rolling = RollingFileWriterBuilder::new_with_default_file_size(
                parquet,
                table.file_io().clone(),
                DefaultLocationGenerator::new(table.metadata())?,
                DefaultFileNameGenerator::new(
                    format!("rust-{}", std::process::id() as u128 + std::time::UNIX_EPOCH.elapsed()?.as_nanos()),
                    None,
                    iceberg::spec::DataFileFormat::Parquet,
                ),
            );
            let mut writer = DataFileWriterBuilder::new(rolling).build(None).await?;
            writer.write(batch).await?;
            let files = writer.close().await?;
            let tx = Transaction::new(&table);
            let tx = tx.fast_append().add_data_files(files).apply(tx)?;
            tx.commit(&catalog).await?;
        }
        "read" => {
            let columns: Vec<String> = serde_json::from_value(input["columns"].clone())?;
            let names: Vec<&str> = columns.iter().map(String::as_str).collect();
            let full = attempt(read(&table, &names, None).await);
            let mut project = serde_json::Map::new();
            for column in names.iter().filter(|c| **c != "id") {
                project.insert(column.to_string(), attempt(read(&table, &["id", column], None).await));
            }
            let mut filter = Vec::new();
            for p in input["predicates"].as_array().ok_or("predicates must be an array")? {
                let result = match predicate(p) {
                    Ok(predicate) => read(&table, &["id"], Some(predicate)).await,
                    Err(e) => Err(e),
                };
                filter.push(attempt(result.map(|r| r.into_iter().map(|row| row[0].clone()).collect())));
            }
            let out = json!({ "full": full, "project": project, "filter": filter });
            std::fs::write(&args[4], out.to_string())?;
        }
        other => return Err(format!("unknown step {other}").into()),
    }
    Ok(())
}

fn predicate(p: &Value) -> Result<Predicate> {
    for (key, all) in [("all", true), ("any", false)] {
        if let Some(parts) = p[key].as_array() {
            let mut parts = parts.iter().map(predicate).collect::<Result<Vec<_>>>()?.into_iter();
            let first = parts.next().ok_or("empty filter")?;
            return Ok(parts.fold(first, |a, b| if all { a.and(b) } else { a.or(b) }));
        }
    }
    let text = |key: &str| p[key].as_str().unwrap_or_default();
    let column = Reference::new(text("column"));
    let op = text("op");
    if op == "is_null" {
        return Ok(column.is_null());
    }
    if op == "not_null" {
        return Ok(column.is_not_null());
    }
    let datum = |value: &str| -> Result<Datum> {
        Ok(match text("type") {
            "int" => Datum::int(value.parse::<i32>()?),
            "bigint" => Datum::long(value.parse::<i64>()?),
            "float" => Datum::float(value.parse::<f32>()?),
            "double" => Datum::double(value.parse::<f64>()?),
            "string" => Datum::string(value),
            "date" => Datum::date_from_str(value)?,
            "timestamp_ntz" => Datum::timestamp_from_str(value)?,
            _ => Datum::decimal_from_str(value)?,
        })
    };
    if op == "in" || op == "not_in" {
        let values = p["values"]
            .as_array()
            .ok_or("values must be an array")?
            .iter()
            .map(|v| datum(v.as_str().unwrap_or_default()))
            .collect::<Result<Vec<_>>>()?;
        return Ok(if op == "in" { column.is_in(values) } else { column.is_not_in(values) });
    }
    let value = datum(text("value"))?;
    Ok(match op {
        "eq" => column.equal_to(value),
        "ne" => column.not_equal_to(value),
        "lt" => column.less_than(value),
        "le" => column.less_than_or_equal_to(value),
        "gt" => column.greater_than(value),
        "ge" => column.greater_than_or_equal_to(value),
        "starts" => column.starts_with(value),
        "not_starts" => column.not_starts_with(value),
        other => return Err(format!("unknown op {other}").into()),
    })
}

fn attempt(result: Result<Vec<Value>>) -> Value {
    match result {
        Ok(rows) => Value::Array(rows),
        Err(e) => json!({ "error": e.to_string() }),
    }
}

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
