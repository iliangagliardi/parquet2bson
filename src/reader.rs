use std::path::Path;

use anyhow::{Context, Result};
use arrow_array::RecordBatch;
use parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder;
use tracing::debug;

/// Read a single row group from already-loaded Parquet bytes.
///
/// `bytes` is a cheap `Bytes::clone()` (Arc reference count increment — O(1),
/// no copy). The file is loaded once externally and shared across all calls.
pub fn read_row_group(
    bytes: bytes::Bytes,
    row_group_index: usize,
    batch_size: usize,
) -> Result<Vec<RecordBatch>> {
    let builder = ParquetRecordBatchReaderBuilder::try_new(bytes)
        .with_context(|| format!("parsing parquet for row group {}", row_group_index))?;

    debug!(
        row_group = row_group_index,
        total = builder.metadata().num_row_groups(),
        "Reading row group"
    );

    let reader = builder
        .with_row_groups(vec![row_group_index])
        .with_batch_size(batch_size)
        .build()
        .with_context(|| format!("building reader for row group {}", row_group_index))?;

    let batches: Vec<RecordBatch> = reader
        .collect::<std::result::Result<Vec<_>, _>>()
        .with_context(|| format!("reading batches from row group {}", row_group_index))?;

    Ok(batches)
}

/// Load an entire Parquet file into a shared `Bytes` buffer (one allocation).
/// `Bytes::clone()` is O(1) — callers can pass it to `read_row_group` cheaply.
pub fn load_file(path: &Path) -> Result<bytes::Bytes> {
    let raw =
        std::fs::read(path).with_context(|| format!("reading {}", path.display()))?;
    Ok(bytes::Bytes::from(raw))
}

/// Collect all .parquet files from a directory (optionally recursive).
/// Results are sorted for deterministic ordering.
pub fn collect_parquet_files(dir: &Path, recursive: bool) -> Result<Vec<std::path::PathBuf>> {
    let mut files = Vec::new();
    collect_inner(dir, recursive, &mut files)?;
    files.sort();
    Ok(files)
}

fn collect_inner(dir: &Path, recursive: bool, acc: &mut Vec<std::path::PathBuf>) -> Result<()> {
    for entry in
        std::fs::read_dir(dir).with_context(|| format!("reading directory {}", dir.display()))?
    {
        let entry = entry?;
        let path = entry.path();
        if path.is_dir() && recursive {
            collect_inner(&path, recursive, acc)?;
        } else if path.is_file() {
            if let Some(ext) = path.extension() {
                if ext.eq_ignore_ascii_case("parquet") {
                    acc.push(path);
                }
            }
        }
    }
    Ok(())
}
