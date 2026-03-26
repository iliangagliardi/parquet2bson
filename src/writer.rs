//! Buffered BSON writer with rejection-file support.

use std::fs::{self, File, OpenOptions};
use std::io::{BufWriter, Write};
use std::path::Path;

use anyhow::{Context, Result};
use tracing::info;

use crate::converter::RejectedDocument;

const BUF_CAPACITY: usize = 4 * 1024 * 1024; // 4 MB write buffer

/// Manages output for one collection: a single BSON file + optional rejection file.
pub struct CollectionWriter {
    total_bytes: u64,
    docs_written: u64,
    writer: BufWriter<File>,
}

impl CollectionWriter {
    /// Create a new writer. Creates `<output_dir>/<db_name>/<collection_name>.bson`.
    pub fn new(output_dir: &Path, db_name: &str, collection_name: &str) -> Result<Self> {
        let dir = output_dir.join(db_name);
        fs::create_dir_all(&dir)
            .with_context(|| format!("creating output directory {}", dir.display()))?;

        let path = dir.join(format!("{}.bson", collection_name));
        let file = OpenOptions::new()
            .create(true)
            .write(true)
            .truncate(true)
            .open(&path)
            .with_context(|| format!("creating BSON output file {}", path.display()))?;

        info!(path = %path.display(), "Opened BSON output file");

        Ok(Self {
            total_bytes: 0,
            docs_written: 0,
            writer: BufWriter::with_capacity(BUF_CAPACITY, file),
        })
    }

    /// Append a buffer of pre-serialized BSON documents.
    pub fn write_bson_buffer(&mut self, buf: &[u8], doc_count: usize) -> Result<()> {
        self.writer.write_all(buf).context("writing BSON buffer")?;
        self.total_bytes += buf.len() as u64;
        self.docs_written += doc_count as u64;
        Ok(())
    }

    /// Flush the write buffer to disk.
    pub fn flush(&mut self) -> Result<()> {
        self.writer.flush().context("flushing BSON writer")
    }

    pub fn total_bytes(&self) -> u64 {
        self.total_bytes
    }
}

impl Drop for CollectionWriter {
    fn drop(&mut self) {
        let _ = self.writer.flush();
    }
}

/// Write rejected documents to a `.rejected.jsonl` file.
pub fn write_rejected(
    output_dir: &Path,
    db_name: &str,
    collection_name: &str,
    rejected: &[RejectedDocument],
    source_file: &str,
) -> Result<String> {
    let dir = output_dir.join(db_name);
    fs::create_dir_all(&dir)?;

    let path = dir.join(format!("{}.rejected.jsonl", collection_name));
    let file = OpenOptions::new()
        .create(true)
        .append(true)
        .open(&path)
        .with_context(|| format!("opening rejection file {}", path.display()))?;
    let mut writer = BufWriter::new(file);

    for doc in rejected {
        let line = serde_json::json!({
            "row_index": doc.row_index,
            "size_bytes": doc.size_bytes,
            "source_file": source_file,
            "error": format!("Document exceeds 16MB BSON limit ({} bytes)", doc.size_bytes),
            "partial_document": doc.partial_json,
        });
        writeln!(writer, "{}", line)?;
    }

    writer.flush()?;
    Ok(path.to_string_lossy().into_owned())
}
