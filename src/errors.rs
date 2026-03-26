use std::path::PathBuf;
use thiserror::Error;

/// Top-level application errors
#[allow(dead_code)]
#[derive(Debug, Error)]
pub enum AppError {
    #[error("Input path not found or unreadable: {path}")]
    InputNotFound { path: PathBuf },

    #[error("Invalid or corrupt Parquet file: {path} — {source}")]
    InvalidParquet {
        path: PathBuf,
        source: parquet::errors::ParquetError,
    },

    #[error("Output directory not writable: {path} — {source}")]
    OutputNotWritable {
        path: PathBuf,
        source: std::io::Error,
    },

    #[error("I/O error on {path}: {source}")]
    Io {
        path: PathBuf,
        source: std::io::Error,
    },

    #[error("Out of memory — consider using --memory-limit to cap RSS")]
    OutOfMemory,

    #[error("BSON serialization error on row {row_index}: {source}")]
    BsonSerialization {
        row_index: usize,
        source: bson::ser::Error,
    },

    #[error("UTF-8 validation failed in column '{column}' at row {row}: {source}")]
    Utf8Error {
        column: String,
        row: usize,
        source: std::str::Utf8Error,
    },

    #[error("{0}")]
    Other(#[from] anyhow::Error),
}

/// Warning-level events that do not stop processing
#[allow(dead_code)]
#[derive(Debug, Clone)]
pub enum ProcessingWarning {
    UnsupportedColumnType {
        column: String,
        type_name: String,
    },
    DocumentTooLarge {
        row_index: usize,
        size_bytes: usize,
        source_file: String,
    },
}

impl std::fmt::Display for ProcessingWarning {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            ProcessingWarning::UnsupportedColumnType { column, type_name } => {
                write!(
                    f,
                    "Unsupported column type '{}' for column '{}' — column will be skipped",
                    type_name, column
                )
            }
            ProcessingWarning::DocumentTooLarge {
                row_index,
                size_bytes,
                source_file,
            } => {
                write!(
                    f,
                    "Document at row {} in '{}' exceeds 16MB ({} bytes) — written to rejection file",
                    row_index, source_file, size_bytes
                )
            }
        }
    }
}

/// Accumulated statistics for the conversion run
#[derive(Debug, Default, Clone)]
pub struct ConversionSummary {
    pub files_processed: u64,
    pub files_skipped: u64,
    pub documents_written: u64,
    pub documents_rejected: u64,
    pub bytes_written: u64,
    pub elapsed_secs: f64,
    pub rejection_files: Vec<String>,
}

impl ConversionSummary {
    pub fn merge(&mut self, other: &ConversionSummary) {
        self.files_processed += other.files_processed;
        self.files_skipped += other.files_skipped;
        self.documents_written += other.documents_written;
        self.documents_rejected += other.documents_rejected;
        self.bytes_written += other.bytes_written;
        for rf in &other.rejection_files {
            if !self.rejection_files.contains(rf) {
                self.rejection_files.push(rf.clone());
            }
        }
    }

    pub fn print(&self) {
        let throughput_docs = if self.elapsed_secs > 0.0 {
            self.documents_written as f64 / self.elapsed_secs
        } else {
            0.0
        };
        let throughput_mb = if self.elapsed_secs > 0.0 {
            (self.bytes_written as f64 / 1_048_576.0) / self.elapsed_secs
        } else {
            0.0
        };
        let gb_written = self.bytes_written as f64 / 1_073_741_824.0;

        println!("\n=== Conversion Summary ===");
        println!("Files processed:    {}", self.files_processed);
        println!("Files skipped:      {}", self.files_skipped);
        println!(
            "Documents written:   {}",
            format_number(self.documents_written)
        );
        if self.documents_rejected > 0 {
            println!(
                "Documents rejected:  {} (see {})",
                self.documents_rejected,
                self.rejection_files.join(", ")
            );
        } else {
            println!("Documents rejected:  0");
        }
        println!("Total bytes written: {:.1} GB", gb_written);
        println!("Elapsed time:        {:.1}s", self.elapsed_secs);
        println!(
            "Throughput:          {:.0} docs/sec ({:.0} MB/s)",
            throughput_docs, throughput_mb
        );
    }
}

fn format_number(n: u64) -> String {
    let s = n.to_string();
    let mut result = String::new();
    for (i, c) in s.chars().rev().enumerate() {
        if i > 0 && i % 3 == 0 {
            result.push(',');
        }
        result.push(c);
    }
    result.chars().rev().collect()
}
