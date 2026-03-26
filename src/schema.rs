use arrow_schema::{DataType, Field, Schema};
use tracing::warn;

/// BSON-compatible representation of a column's type mapping
#[derive(Debug, Clone, PartialEq)]
pub enum BsonFieldType {
    Boolean,
    Int32,
    Int64,
    Double,
    String,
    Binary,        // subtype 0x00
    Uuid,          // subtype 0x04
    DateTime,
    Decimal128,
    Array(Box<BsonFieldType>),
    Document,
    Null,
    Unsupported(String),
}

/// A validated mapping of a Parquet/Arrow field to a BSON field type
#[derive(Debug, Clone)]
pub struct MappedField {
    pub name: String,
    pub bson_type: BsonFieldType,
    pub nullable: bool,
}

/// Analyse an Arrow schema and return a list of supported mapped fields.
/// Unsupported fields are logged as warnings and excluded from the output.
pub fn analyse_schema(schema: &Schema) -> Vec<MappedField> {
    schema
        .fields()
        .iter()
        .filter_map(|field| {
            let bson_type = map_data_type(field.data_type(), field.name());
            match &bson_type {
                BsonFieldType::Unsupported(type_name) => {
                    warn!(
                        column = %field.name(),
                        arrow_type = %type_name,
                        "Unsupported Arrow type — column will be skipped"
                    );
                    None
                }
                _ => Some(MappedField {
                    name: field.name().clone(),
                    bson_type,
                    nullable: field.is_nullable(),
                }),
            }
        })
        .collect()
}

/// Map an Arrow DataType to a BsonFieldType.
pub fn map_data_type(dt: &DataType, field_name: &str) -> BsonFieldType {
    match dt {
        DataType::Boolean => BsonFieldType::Boolean,
        DataType::Int8 | DataType::Int16 | DataType::Int32 => BsonFieldType::Int32,
        DataType::UInt8 | DataType::UInt16 => BsonFieldType::Int32,
        DataType::Int64 | DataType::UInt32 | DataType::UInt64 => BsonFieldType::Int64,
        DataType::Float16 | DataType::Float32 => BsonFieldType::Double,
        DataType::Float64 => BsonFieldType::Double,
        DataType::Utf8 | DataType::LargeUtf8 => BsonFieldType::String,
        DataType::Binary | DataType::LargeBinary => BsonFieldType::Binary,
        DataType::FixedSizeBinary(16) => BsonFieldType::Uuid,
        DataType::FixedSizeBinary(_) => BsonFieldType::Binary,
        DataType::Date32 | DataType::Date64 => BsonFieldType::DateTime,
        DataType::Timestamp(_, _) => BsonFieldType::DateTime,
        DataType::Time32(_) | DataType::Time64(_) => BsonFieldType::Int64,
        DataType::Decimal128(_, _) | DataType::Decimal256(_, _) => BsonFieldType::Decimal128,
        DataType::List(inner) | DataType::LargeList(inner) | DataType::FixedSizeList(inner, _) => {
            let inner_type = map_data_type(inner.data_type(), field_name);
            match inner_type {
                BsonFieldType::Unsupported(_) => {
                    warn!(
                        column = %field_name,
                        inner_type = %inner.data_type(),
                        "List has unsupported inner type — column will be skipped"
                    );
                    BsonFieldType::Unsupported(format!("List<{}>", inner.data_type()))
                }
                t => BsonFieldType::Array(Box::new(t)),
            }
        }
        DataType::Map(_, _) => BsonFieldType::Document,
        DataType::Struct(_) => BsonFieldType::Document,
        DataType::Null => BsonFieldType::Null,
        other => BsonFieldType::Unsupported(format!("{:?}", other)),
    }
}

/// Print a human-readable schema summary (for --dry-run)
pub fn print_schema_summary(schema: &Schema, mapped: &[MappedField]) {
    println!("\n=== Schema Analysis ===");
    println!("{:<30} {:<30} {:<15} {}", "Column", "Arrow Type", "BSON Type", "Nullable");
    println!("{}", "-".repeat(90));

    let field_map: std::collections::HashMap<&str, &Field> = schema
        .fields()
        .iter()
        .map(|f| (f.name().as_str(), f.as_ref()))
        .collect();

    for mf in mapped {
        let arrow_type = field_map
            .get(mf.name.as_str())
            .map(|f| format!("{:?}", f.data_type()))
            .unwrap_or_else(|| "unknown".into());
        println!(
            "{:<30} {:<30} {:<15} {}",
            mf.name,
            arrow_type,
            format!("{:?}", mf.bson_type),
            if mf.nullable { "yes" } else { "no" }
        );
    }

    let skipped = schema.fields().len() - mapped.len();
    if skipped > 0 {
        println!("\n[!] {} column(s) skipped due to unsupported types", skipped);
    }
    println!();
}
