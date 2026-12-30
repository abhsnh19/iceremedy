//! Rust side of the harness. Usage: rust-writer <append|read> <table>
use std::{collections::HashMap, sync::Arc};

use arrow_array::{Array, ArrayRef, Int64Array, RecordBatch, StringArray};
use arrow_schema::DataType;
use futures::TryStreamExt;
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
    let catalog = RestCatalogBuilder::default()
        .with_storage_factory(Arc::new(OpenDalStorageFactory::Fs))
        .load("rest", HashMap::from([("uri".to_string(), "http://rest:8181".to_string())]))
        .await?;
    let table = catalog.load_table(&TableIdent::from_strs(["demo", name])?).await?;

    match step {
        "append" => {
            let iceberg_schema = table.metadata().current_schema().clone();
            let arrow_schema: arrow_schema::Schema = iceberg_schema.as_ref().try_into()?;
            let ids: ArrayRef = Arc::new(Int64Array::from_iter_values(1000..1500));
            let src: ArrayRef = Arc::new(StringArray::from(vec!["writer"; 500]));
            let batch = RecordBatch::try_new(Arc::new(arrow_schema), vec![ids, src])?;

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
            // Plain columns and lineage columns are read separately, so a lineage
            // failure does not hide whether the rows themselves are right.
            let plain = read(&table, &["id", "src"]).await?;
            let lineage = match read(&table, &["id", "_row_id", "_last_updated_sequence_number"]).await {
                Ok(rows) => json!({ "rows": rows }),
                Err(e) => json!({ "error": e.to_string() }),
            };
            let out = json!({ "rows": plain, "lineage": lineage });
            std::fs::write(format!("/out/{name}.rust.json"), out.to_string())?;
        }
        other => return Err(format!("unknown step {other}").into()),
    }
    Ok(())
}

async fn read(table: &iceberg::table::Table, columns: &[&str]) -> Result<Vec<Value>> {
    let scan = table.scan().select(columns.iter().copied()).build()?;
    let batches: Vec<RecordBatch> = scan.to_arrow().await?.try_collect().await?;
    let mut rows = Vec::new();
    for batch in batches {
        // Casting also unpacks run-end or dictionary encoded metadata columns.
        let cols: Vec<ArrayRef> = batch
            .columns()
            .iter()
            .map(|c| {
                let target = if matches!(c.data_type(), DataType::Utf8 | DataType::LargeUtf8) {
                    DataType::Utf8
                } else {
                    DataType::Int64
                };
                arrow_cast::cast(c, &target)
            })
            .collect::<std::result::Result<_, _>>()?;
        for i in 0..batch.num_rows() {
            let row: Vec<Value> = cols
                .iter()
                .map(|c| {
                    if c.is_null(i) {
                        Value::Null
                    } else if let Some(a) = c.as_any().downcast_ref::<Int64Array>() {
                        json!(a.value(i))
                    } else {
                        json!(c.as_any().downcast_ref::<StringArray>().unwrap().value(i))
                    }
                })
                .collect();
            rows.push(Value::Array(row));
        }
    }
    Ok(rows)
}
