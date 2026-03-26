//! Columnar-to-row transposition: Arrow RecordBatch → raw BSON bytes.
//!
//! Hot-path design
//! ---------------
//! * NO `bson::Document` (HashMap) allocation per row.
//! * NO `bson::to_vec` / serde overhead.
//! * Field name cstrings and type-byte headers are pre-encoded ONCE at
//!   schema-analysis time via `precompute_fields`, then reused for every row.
//! * Column indices are pre-looked-up; no `Schema::index_of` inside the loop.
//! * The inner loop performs only direct `Vec<u8>` writes (extend_from_slice,
//!   push, copy_from_slice) — all branch-free for scalar types.

use arrow_array::{array::*, Array, RecordBatch};
use arrow_schema::Schema;
use bson::Decimal128 as BsonDecimal128;
use tracing::warn;

use crate::errors::ProcessingWarning;
use crate::schema::{map_data_type, BsonFieldType, MappedField};

pub const BSON_MAX_DOC_SIZE: usize = 16 * 1024 * 1024; // 16 MB

// ── BSON wire-format type bytes (BSON spec §3) ────────────────────────────────
const TYPE_DOUBLE: u8 = 0x01;
const TYPE_STRING: u8 = 0x02;
const TYPE_DOCUMENT: u8 = 0x03;
const TYPE_ARRAY: u8 = 0x04;
const TYPE_BINARY: u8 = 0x05;
const TYPE_BOOL: u8 = 0x08;
const TYPE_DATETIME: u8 = 0x09;
const TYPE_NULL: u8 = 0x0A;
const TYPE_INT32: u8 = 0x10;
const TYPE_INT64: u8 = 0x12;
const TYPE_DECIMAL128: u8 = 0x13;

// ── Public types ──────────────────────────────────────────────────────────────

/// Output of one batch conversion.
pub struct BatchResult {
    pub docs_written: usize,
    pub rejected: Vec<RejectedDocument>,
    pub warnings: Vec<ProcessingWarning>,
}

/// A row that was rejected because its serialized BSON size exceeds 16 MB.
pub struct RejectedDocument {
    pub row_index: usize,
    pub size_bytes: usize,
    pub partial_json: String,
}

/// Pre-computed per-field encoding data built once from the file's Arrow schema.
/// Reused for every row group and every row — zero per-row allocation.
pub struct EncodedField {
    /// `[0x0A][name_cstring]` — written when the value is null and !omit_nulls.
    pub null_header: Vec<u8>,
    /// `[type_byte][name_cstring]` — written before value bytes.
    pub value_header: Vec<u8>,
    /// BSON type enum — drives the value-writing branch.
    pub bson_type: BsonFieldType,
    /// Pre-looked-up column index in the RecordBatch. None = column absent.
    pub col_idx: Option<usize>,
}

/// Build `EncodedField` list from the mapped schema and the file's Arrow schema.
/// Call once per file, before the row-group loop.
pub fn precompute_fields(mapped: &[MappedField], schema: &Schema) -> Vec<EncodedField> {
    mapped
        .iter()
        .map(|mf| {
            let tb = type_byte_for(&mf.bson_type);
            let col_idx = schema.index_of(&mf.name).ok();

            let mut null_header = Vec::with_capacity(1 + mf.name.len() + 1);
            null_header.push(TYPE_NULL);
            null_header.extend_from_slice(mf.name.as_bytes());
            null_header.push(0x00);

            let mut value_header = Vec::with_capacity(1 + mf.name.len() + 1);
            value_header.push(tb);
            value_header.extend_from_slice(mf.name.as_bytes());
            value_header.push(0x00);

            EncodedField {
                null_header,
                value_header,
                bson_type: mf.bson_type.clone(),
                col_idx,
            }
        })
        .collect()
}

// ── Batch conversion ──────────────────────────────────────────────────────────

/// Convert one Arrow `RecordBatch` into concatenated raw BSON documents.
///
/// Appends to `out`; never clears it. The caller owns and recycles the buffer.
pub fn convert_batch(
    batch: &RecordBatch,
    fields: &[EncodedField],
    omit_nulls: bool,
    row_offset: usize,
    source_file: &str,
    out: &mut Vec<u8>,
) -> BatchResult {
    let num_rows = batch.num_rows();
    let mut docs_written = 0usize;
    let mut rejected: Vec<RejectedDocument> = Vec::new();
    let mut warnings: Vec<ProcessingWarning> = Vec::new();

    // Resolve column array pointers once per batch (O(num_fields), not O(rows)).
    // `batch.column(idx)` is O(1) — returns &Arc<dyn Array>.
    // `.as_ref()` is an Arc deref — zero cost, zero allocation.
    let columns: Vec<Option<&dyn Array>> = fields
        .iter()
        .map(|ef| ef.col_idx.map(|idx| batch.column(idx).as_ref()))
        .collect();

    for row in 0..num_rows {
        let doc_start = out.len();

        // Reserve 4 bytes for the document length prefix (patched after writing).
        out.extend_from_slice(&[0u8; 4]);

        for (ef, col_opt) in fields.iter().zip(columns.iter()) {
            let array = match col_opt {
                Some(a) => *a,
                None => continue,
            };

            if array.is_null(row) {
                if !omit_nulls {
                    out.extend_from_slice(&ef.null_header);
                }
                continue;
            }

            // Write [type_byte][name_cstring], then the value bytes.
            // On failure, roll back to field_start and optionally insert null.
            let field_start = out.len();
            out.extend_from_slice(&ef.value_header);

            if !write_value(out, array, row, &ef.bson_type, &mut warnings) {
                out.truncate(field_start);
                if !omit_nulls {
                    out.extend_from_slice(&ef.null_header);
                }
            }
        }

        // BSON document terminator byte.
        out.push(0x00);

        // Patch the 4-byte little-endian document length.
        let doc_len = (out.len() - doc_start) as i32;
        out[doc_start..doc_start + 4].copy_from_slice(&doc_len.to_le_bytes());

        // 16 MB document size guard.
        let doc_size = out.len() - doc_start;
        if doc_size > BSON_MAX_DOC_SIZE {
            let abs_row = row_offset + row;
            out.truncate(doc_start); // discard oversized document from output
            rejected.push(RejectedDocument {
                row_index: abs_row,
                size_bytes: doc_size,
                partial_json: format!(
                    "{{\"_error\":\"document exceeds 16MB\",\"size_bytes\":{},\"row_index\":{},\"source\":\"{}\"}}",
                    doc_size, abs_row, source_file
                ),
            });
        } else {
            docs_written += 1;
        }
    }

    BatchResult {
        docs_written,
        rejected,
        warnings,
    }
}

// ── Value writers ─────────────────────────────────────────────────────────────

/// Write a BSON value for `bson_type` from `array[row]` into `out`.
///
/// Guarantees: if it returns `false`, `out` is restored to its state on entry.
fn write_value(
    out: &mut Vec<u8>,
    array: &dyn Array,
    row: usize,
    bson_type: &BsonFieldType,
    warnings: &mut Vec<ProcessingWarning>,
) -> bool {
    let checkpoint = out.len();
    if !write_value_inner(out, array, row, bson_type, warnings) {
        out.truncate(checkpoint);
        false
    } else {
        true
    }
}

#[inline]
fn write_value_inner(
    out: &mut Vec<u8>,
    array: &dyn Array,
    row: usize,
    bson_type: &BsonFieldType,
    warnings: &mut Vec<ProcessingWarning>,
) -> bool {
    match bson_type {
        // ── Scalar types ──────────────────────────────────────────────────────
        BsonFieldType::Boolean => {
            if let Some(a) = array.as_any().downcast_ref::<BooleanArray>() {
                out.push(if a.value(row) { 0x01 } else { 0x00 });
                true
            } else {
                false
            }
        }

        BsonFieldType::Int32 => {
            if let Some(a) = array.as_any().downcast_ref::<Int32Array>() {
                out.extend_from_slice(&a.value(row).to_le_bytes());
            } else if let Some(a) = array.as_any().downcast_ref::<Int16Array>() {
                out.extend_from_slice(&(a.value(row) as i32).to_le_bytes());
            } else if let Some(a) = array.as_any().downcast_ref::<Int8Array>() {
                out.extend_from_slice(&(a.value(row) as i32).to_le_bytes());
            } else if let Some(a) = array.as_any().downcast_ref::<UInt8Array>() {
                out.extend_from_slice(&(a.value(row) as i32).to_le_bytes());
            } else if let Some(a) = array.as_any().downcast_ref::<UInt16Array>() {
                out.extend_from_slice(&(a.value(row) as i32).to_le_bytes());
            } else {
                return false;
            }
            true
        }

        BsonFieldType::Int64 => {
            if let Some(a) = array.as_any().downcast_ref::<Int64Array>() {
                out.extend_from_slice(&a.value(row).to_le_bytes());
            } else if let Some(a) = array.as_any().downcast_ref::<UInt32Array>() {
                out.extend_from_slice(&(a.value(row) as i64).to_le_bytes());
            } else if let Some(a) = array.as_any().downcast_ref::<UInt64Array>() {
                out.extend_from_slice(&(a.value(row) as i64).to_le_bytes());
            } else if let Some(a) = array.as_any().downcast_ref::<Time32SecondArray>() {
                out.extend_from_slice(&(a.value(row) as i64).to_le_bytes());
            } else if let Some(a) = array.as_any().downcast_ref::<Time32MillisecondArray>() {
                out.extend_from_slice(&(a.value(row) as i64).to_le_bytes());
            } else if let Some(a) = array.as_any().downcast_ref::<Time64MicrosecondArray>() {
                out.extend_from_slice(&a.value(row).to_le_bytes());
            } else if let Some(a) = array.as_any().downcast_ref::<Time64NanosecondArray>() {
                out.extend_from_slice(&a.value(row).to_le_bytes());
            } else {
                return false;
            }
            true
        }

        BsonFieldType::Double => {
            if let Some(a) = array.as_any().downcast_ref::<Float64Array>() {
                out.extend_from_slice(&a.value(row).to_le_bytes());
            } else if let Some(a) = array.as_any().downcast_ref::<Float32Array>() {
                out.extend_from_slice(&(a.value(row) as f64).to_le_bytes());
            } else if let Some(a) = array.as_any().downcast_ref::<Float16Array>() {
                out.extend_from_slice(&(f32::from(a.value(row)) as f64).to_le_bytes());
            } else {
                return false;
            }
            true
        }

        BsonFieldType::String => {
            // Avoid .to_string() — write the &str bytes directly with no heap copy.
            if let Some(a) = array.as_any().downcast_ref::<StringArray>() {
                write_bson_string(out, a.value(row).as_bytes());
            } else if let Some(a) = array.as_any().downcast_ref::<LargeStringArray>() {
                write_bson_string(out, a.value(row).as_bytes());
            } else {
                return false;
            }
            true
        }

        BsonFieldType::Binary => {
            if let Some(a) = array.as_any().downcast_ref::<BinaryArray>() {
                write_bson_binary(out, 0x00, a.value(row));
            } else if let Some(a) = array.as_any().downcast_ref::<LargeBinaryArray>() {
                write_bson_binary(out, 0x00, a.value(row));
            } else if let Some(a) = array.as_any().downcast_ref::<FixedSizeBinaryArray>() {
                write_bson_binary(out, 0x00, a.value(row));
            } else {
                return false;
            }
            true
        }

        BsonFieldType::Uuid => {
            if let Some(a) = array.as_any().downcast_ref::<FixedSizeBinaryArray>() {
                let data = a.value(row);
                let subtype = if data.len() == 16 { 0x04u8 } else { 0x00u8 };
                write_bson_binary(out, subtype, data);
                true
            } else {
                false
            }
        }

        BsonFieldType::DateTime => write_datetime(out, array, row),

        // Decimal128: the one type we still lean on the bson crate for (IEEE 754
        // decimal128 encoding).  Everything else is raw bytes.
        BsonFieldType::Decimal128 => write_decimal128(out, array, row, warnings),

        // ── Composite types ───────────────────────────────────────────────────
        BsonFieldType::Array(inner_type) => write_bson_array(out, array, row, inner_type, warnings),

        BsonFieldType::Document => write_bson_document(out, array, row, warnings),

        // Null type byte was already written as the field header; no value bytes.
        BsonFieldType::Null => true,

        BsonFieldType::Unsupported(_) => false,
    }
}

// ── DateTime ──────────────────────────────────────────────────────────────────

fn write_datetime(out: &mut Vec<u8>, array: &dyn Array, row: usize) -> bool {
    let ms: i64 = if let Some(a) = array.as_any().downcast_ref::<Date32Array>() {
        (a.value(row) as i64) * 86_400_000
    } else if let Some(a) = array.as_any().downcast_ref::<Date64Array>() {
        a.value(row)
    } else if let Some(a) = array.as_any().downcast_ref::<TimestampMillisecondArray>() {
        a.value(row)
    } else if let Some(a) = array.as_any().downcast_ref::<TimestampMicrosecondArray>() {
        a.value(row) / 1_000
    } else if let Some(a) = array.as_any().downcast_ref::<TimestampNanosecondArray>() {
        a.value(row) / 1_000_000
    } else if let Some(a) = array.as_any().downcast_ref::<TimestampSecondArray>() {
        a.value(row) * 1_000
    } else {
        return false;
    };
    out.extend_from_slice(&ms.to_le_bytes());
    true
}

// ── Decimal128 ────────────────────────────────────────────────────────────────

fn write_decimal128(
    out: &mut Vec<u8>,
    array: &dyn Array,
    row: usize,
    _warnings: &mut Vec<ProcessingWarning>,
) -> bool {
    if let Some(a) = array.as_any().downcast_ref::<Decimal128Array>() {
        let raw = a.value(row);
        let scale = a.scale() as u32;
        let s = format_decimal128(raw, scale);
        match s.parse::<BsonDecimal128>() {
            Ok(d) => {
                // d.bytes() returns the raw 16-byte IEEE 754 decimal128 representation.
                out.extend_from_slice(&d.bytes());
                true
            }
            Err(_) => {
                warn!(value = %s, "Decimal128 parse failed — field will be null");
                false
            }
        }
    } else {
        false
    }
}

// ── BSON Array ────────────────────────────────────────────────────────────────

fn write_bson_array(
    out: &mut Vec<u8>,
    array: &dyn Array,
    row: usize,
    inner_type: &BsonFieldType,
    warnings: &mut Vec<ProcessingWarning>,
) -> bool {
    let inner_tb = type_byte_for(inner_type);

    macro_rules! do_list {
        ($T:ty) => {
            if let Some(arr) = array.as_any().downcast_ref::<$T>() {
                let offsets = arr.offsets();
                let start = offsets[row] as usize;
                let end = offsets[row + 1] as usize;
                let values = arr.values(); // Arc<dyn Array> — O(1) Arc bump

                let doc_pos = begin_doc(out);
                for i in start..end {
                    // itoa::Buffer is stack-allocated (~40 bytes); zero heap cost.
                    let mut key_buf = itoa::Buffer::new();
                    let key_bytes = key_buf.format(i - start).as_bytes();

                    if values.is_null(i) {
                        out.push(TYPE_NULL);
                        write_cstring(out, key_bytes);
                    } else {
                        let elem_start = out.len();
                        out.push(inner_tb);
                        write_cstring(out, key_bytes);
                        if !write_value(out, values.as_ref(), i, inner_type, warnings) {
                            // Failed — replace with null element
                            out.truncate(elem_start);
                            out.push(TYPE_NULL);
                            write_cstring(out, key_bytes);
                        }
                    }
                }
                end_doc(out, doc_pos);
                return true;
            }
        };
    }
    do_list!(ListArray);
    do_list!(LargeListArray);
    false
}

// ── BSON Document (Struct + Map) ──────────────────────────────────────────────

fn write_bson_document(
    out: &mut Vec<u8>,
    array: &dyn Array,
    row: usize,
    warnings: &mut Vec<ProcessingWarning>,
) -> bool {
    // ── StructArray path ──────────────────────────────────────────────────────
    if let Some(sa) = array.as_any().downcast_ref::<StructArray>() {
        let doc_pos = begin_doc(out);
        for (col_idx, field) in sa.fields().iter().enumerate() {
            let child = sa.column(col_idx);
            let child_type = map_data_type(field.data_type(), field.name());
            let name_bytes = field.name().as_bytes();

            if child.is_null(row) {
                out.push(TYPE_NULL);
                write_cstring(out, name_bytes);
                continue;
            }
            let elem_start = out.len();
            out.push(type_byte_for(&child_type));
            write_cstring(out, name_bytes);
            if !write_value(out, child.as_ref(), row, &child_type, warnings) {
                out.truncate(elem_start);
                out.push(TYPE_NULL);
                write_cstring(out, name_bytes);
            }
        }
        end_doc(out, doc_pos);
        return true;
    }

    // ── MapArray path (keys must be strings) ─────────────────────────────────
    if let Some(ma) = array.as_any().downcast_ref::<MapArray>() {
        let offsets = ma.offsets();
        let start = offsets[row] as usize;
        let end = offsets[row + 1] as usize;
        let keys = ma.keys();
        let values = ma.values();

        let keys_str = match keys.as_any().downcast_ref::<StringArray>() {
            Some(k) => k,
            None => return false, // non-string keys unsupported
        };
        let val_type = map_data_type(values.data_type(), "map_value");

        let doc_pos = begin_doc(out);
        for i in start..end {
            let key_bytes = keys_str.value(i).as_bytes();
            if values.is_null(i) {
                out.push(TYPE_NULL);
                write_cstring(out, key_bytes);
                continue;
            }
            let elem_start = out.len();
            out.push(type_byte_for(&val_type));
            write_cstring(out, key_bytes);
            if !write_value(out, values.as_ref(), i, &val_type, warnings) {
                out.truncate(elem_start);
                out.push(TYPE_NULL);
                write_cstring(out, key_bytes);
            }
        }
        end_doc(out, doc_pos);
        return true;
    }

    false
}

// ── Raw BSON primitives ───────────────────────────────────────────────────────

/// BSON string encoding: [i32 byte-length-including-null][bytes][0x00]
#[inline]
fn write_bson_string(out: &mut Vec<u8>, bytes: &[u8]) {
    let len = bytes.len() as i32 + 1;
    out.extend_from_slice(&len.to_le_bytes());
    out.extend_from_slice(bytes);
    out.push(0x00);
}

/// BSON binary encoding: [i32 data-length][subtype-byte][data]
#[inline]
fn write_bson_binary(out: &mut Vec<u8>, subtype: u8, data: &[u8]) {
    out.extend_from_slice(&(data.len() as i32).to_le_bytes());
    out.push(subtype);
    out.extend_from_slice(data);
}

/// BSON cstring (field name): [bytes][0x00]
#[inline]
fn write_cstring(out: &mut Vec<u8>, s: &[u8]) {
    out.extend_from_slice(s);
    out.push(0x00);
}

/// Reserve 4 bytes for a document/array length prefix. Returns the patch position.
#[inline]
fn begin_doc(out: &mut Vec<u8>) -> usize {
    let pos = out.len();
    out.extend_from_slice(&[0u8; 4]);
    pos
}

/// Write the BSON document terminator and patch the length at `start_pos`.
#[inline]
fn end_doc(out: &mut Vec<u8>, start_pos: usize) {
    out.push(0x00);
    let len = (out.len() - start_pos) as i32;
    out[start_pos..start_pos + 4].copy_from_slice(&len.to_le_bytes());
}

// ── Utilities ─────────────────────────────────────────────────────────────────

/// Map a `BsonFieldType` to its single-byte BSON type identifier.
#[inline]
pub fn type_byte_for(t: &BsonFieldType) -> u8 {
    match t {
        BsonFieldType::Boolean => TYPE_BOOL,
        BsonFieldType::Int32 => TYPE_INT32,
        BsonFieldType::Int64 => TYPE_INT64,
        BsonFieldType::Double => TYPE_DOUBLE,
        BsonFieldType::String => TYPE_STRING,
        BsonFieldType::Binary | BsonFieldType::Uuid => TYPE_BINARY,
        BsonFieldType::DateTime => TYPE_DATETIME,
        BsonFieldType::Decimal128 => TYPE_DECIMAL128,
        BsonFieldType::Array(_) => TYPE_ARRAY,
        BsonFieldType::Document => TYPE_DOCUMENT,
        BsonFieldType::Null | BsonFieldType::Unsupported(_) => TYPE_NULL,
    }
}

fn format_decimal128(value: i128, scale: u32) -> String {
    if scale == 0 {
        return value.to_string();
    }
    let negative = value < 0;
    let abs_val = value.unsigned_abs();
    let pow10 = 10u128.pow(scale);
    let integer_part = abs_val / pow10;
    let fractional_part = abs_val % pow10;
    format!(
        "{}{}.{:0>width$}",
        if negative { "-" } else { "" },
        integer_part,
        fractional_part,
        width = scale as usize
    )
}
