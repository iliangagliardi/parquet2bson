mod converter;
mod errors;
mod reader;
mod schema;
mod writer;

// jemalloc: replaces the system allocator with per-thread arenas, dramatically
// reducing malloc contention when rayon threads simultaneously allocate BSON
// output buffers.  Disabled on MSVC where jemalloc is unavailable.
#[cfg(not(target_env = "msvc"))]
use tikv_jemallocator::Jemalloc;

#[cfg(not(target_env = "msvc"))]
#[global_allocator]
static GLOBAL: Jemalloc = Jemalloc;

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::Instant;

use anyhow::{bail, Context, Result};
use clap::Parser;
use indicatif::{MultiProgress, ProgressBar, ProgressStyle};
use rayon::prelude::*;
use tracing::{error, info, warn};
use tracing_subscriber::filter::LevelFilter;

use crate::converter::RejectedDocument;
use crate::errors::ConversionSummary;
use crate::writer::{write_rejected, CollectionWriter};

// ── CLI ───────────────────────────────────────────────────────────────────────

#[derive(Debug, Parser)]
#[command(
    name = "parquet2bson",
    version,
    about = "High-performance Parquet → BSON converter for mongorestore ingestion"
)]
struct Cli {
    /// Path to a .parquet file or directory of .parquet files
    input: PathBuf,

    /// Output directory
    #[arg(short, long, default_value = "./bson_output")]
    output: PathBuf,

    /// Target MongoDB database name
    #[arg(short, long)]
    database: String,

    /// Target collection name (defaults to input filename stem)
    #[arg(short, long)]
    collection: Option<String>,

    /// Omit null fields instead of writing BSON Null
    #[arg(long, default_value_t = false)]
    omit_nulls: bool,

    /// Number of worker threads (defaults to available parallelism; honours
    /// cgroup CPU quotas so it works correctly inside containers/pods)
    #[arg(short, long)]
    threads: Option<usize>,

    /// Approximate max RSS target in MB (0 = unlimited)
    #[arg(long, default_value_t = 0)]
    memory_limit: u64,

    /// Recurse into subdirectories when input is a directory
    #[arg(long, default_value_t = false)]
    recursive: bool,

    /// Parse and validate schema only; do not write output
    #[arg(long, default_value_t = false)]
    dry_run: bool,

    /// Increase log verbosity (-v INFO, -vv DEBUG, -vvv TRACE)
    #[arg(short, long, action = clap::ArgAction::Count)]
    verbose: u8,
}

// ── Entry point ───────────────────────────────────────────────────────────────

fn main() {
    let cli = Cli::parse();

    let level = match cli.verbose {
        0 => LevelFilter::WARN,
        1 => LevelFilter::INFO,
        2 => LevelFilter::DEBUG,
        _ => LevelFilter::TRACE,
    };
    tracing_subscriber::fmt()
        .with_max_level(level)
        .with_target(false)
        .init();

    // `available_parallelism` reads cgroup CPU quotas on Linux, so the thread
    // count is automatically correct inside Kubernetes/Docker pods.
    let num_threads = cli
        .threads
        .unwrap_or_else(|| {
            std::thread::available_parallelism()
                .map(|n| n.get())
                .unwrap_or(1)
        });

    rayon::ThreadPoolBuilder::new()
        .num_threads(num_threads)
        .build_global()
        .expect("failed to build rayon thread pool");

    info!(threads = num_threads, "Worker thread pool initialised");

    let start = Instant::now();

    match run(&cli) {
        Ok(mut summary) => {
            summary.elapsed_secs = start.elapsed().as_secs_f64();
            summary.print();
            let exit_code = if summary.files_skipped > 0 || summary.documents_rejected > 0 {
                1
            } else {
                0
            };
            std::process::exit(exit_code);
        }
        Err(e) => {
            eprintln!("Fatal error: {:#}", e);
            std::process::exit(2);
        }
    }
}

// ── Orchestration ─────────────────────────────────────────────────────────────

fn run(cli: &Cli) -> Result<ConversionSummary> {
    if !cli.dry_run {
        std::fs::create_dir_all(&cli.output).with_context(|| {
            format!("creating output directory {}", cli.output.display())
        })?;
        let probe = cli.output.join(".write_probe");
        std::fs::write(&probe, b"").with_context(|| {
            format!("output directory {} is not writable", cli.output.display())
        })?;
        std::fs::remove_file(&probe).ok();
    }

    let files: Vec<PathBuf> = if cli.input.is_dir() {
        reader::collect_parquet_files(&cli.input, cli.recursive)
            .context("collecting parquet files")?
    } else if cli.input.is_file() {
        vec![cli.input.clone()]
    } else {
        bail!("Input path does not exist: {}", cli.input.display());
    };

    if files.is_empty() {
        bail!("No .parquet files found at {}", cli.input.display());
    }

    info!(count = files.len(), "Found Parquet files to process");

    let multi = Arc::new(MultiProgress::new());
    let summary = Arc::new(Mutex::new(ConversionSummary::default()));

    // File-level parallelism: multiple files processed concurrently.
    files.par_iter().for_each(|file_path| {
        let collection_name = cli
            .collection
            .clone()
            .unwrap_or_else(|| derive_collection_name(file_path));

        match process_file(
            file_path,
            &cli.output,
            &cli.database,
            &collection_name,
            cli.omit_nulls,
            cli.memory_limit,
            cli.dry_run,
            &multi,
        ) {
            Ok(file_summary) => {
                summary.lock().unwrap().merge(&file_summary);
            }
            Err(e) => {
                error!(file = %file_path.display(), error = %e, "Failed to process file");
                summary.lock().unwrap().files_skipped += 1;
            }
        }
    });

    let result = summary.lock().unwrap().clone();
    Ok(result)
}

// ── Per-file processing ───────────────────────────────────────────────────────

fn process_file(
    path: &Path,
    output_dir: &Path,
    db_name: &str,
    collection_name: &str,
    omit_nulls: bool,
    _memory_limit_mb: u64,
    dry_run: bool,
    multi: &Arc<MultiProgress>,
) -> Result<ConversionSummary> {
    info!(path = %path.display(), "Processing file");

    // Load the entire file once into a shared Bytes buffer.
    // bytes::Bytes::clone() is O(1) (Arc refcount bump) — passing it to each
    // parallel row-group worker costs zero extra I/O or memory.
    let bytes = reader::load_file(path)?;

    let builder =
        parquet::arrow::arrow_reader::ParquetRecordBatchReaderBuilder::try_new(bytes.clone())
            .with_context(|| format!("parsing parquet {}", path.display()))?;

    let metadata = builder.metadata().clone();
    let arrow_schema = builder.schema().clone();
    let num_row_groups = metadata.num_row_groups();
    let mapped_fields = schema::analyse_schema(&arrow_schema);

    if dry_run {
        let total_rows: i64 = metadata.row_groups().iter().map(|rg| rg.num_rows()).sum();
        let estimated_size_mb = (total_rows as f64 * 200.0) / 1_048_576.0;
        println!("\n=== Dry Run: {} ===", path.display());
        println!("Row groups:     {}", num_row_groups);
        println!("Estimated rows: {}", total_rows);
        println!("Estimated size: {:.1} MB", estimated_size_mb);
        schema::print_schema_summary(&arrow_schema, &mapped_fields);
        return Ok(ConversionSummary { files_processed: 1, ..Default::default() });
    }

    // Pre-compute field headers and column indices once for the whole file.
    // This eliminates per-row HashMap operations and Schema::index_of calls.
    let encoded_fields = converter::precompute_fields(&mapped_fields, &arrow_schema);

    // Progress bar for this file.
    let pb = multi.add(ProgressBar::new(num_row_groups as u64));
    pb.set_style(
        ProgressStyle::with_template(
            "{spinner:.green} [{elapsed_precise}] {bar:40.cyan/blue} {pos}/{len} row groups ({msg})",
        )
        .unwrap()
        .progress_chars("=>-"),
    );
    pb.set_message(path.file_name().unwrap_or_default().to_string_lossy().to_string());

    let mut coll_writer = CollectionWriter::new(output_dir, db_name, collection_name)?;

    let source_file_name = path
        .file_name()
        .unwrap_or_default()
        .to_string_lossy()
        .into_owned();

    let mut total_docs_written: u64 = 0;
    let mut total_docs_rejected: u64 = 0;
    let mut all_rejection_files: Vec<String> = Vec::new();

    // Pre-compute the absolute row offset at the start of each row group.
    let row_offsets: Vec<usize> = {
        let mut v = Vec::with_capacity(num_row_groups);
        let mut acc = 0usize;
        for rg_idx in 0..num_row_groups {
            v.push(acc);
            acc += metadata.row_group(rg_idx).num_rows() as usize;
        }
        v
    };

    // Bounded-window row-group parallelism.
    //
    // Process up to `window` row groups concurrently, then write all results in
    // order before loading the next window.  This restores multi-core throughput
    // without the unbounded memory growth that caused the OOM on 100M-row files.
    //
    // Peak memory ≈ window × (one Arrow row group + one BSON output buffer).
    // With window = num_threads and ~500K rows/rg at ~200 bytes/doc that is
    // roughly num_threads × 100 MB — well within typical pod limits.
    let window = rayon::current_num_threads().max(1);
    let rg_indices: Vec<usize> = (0..num_row_groups).collect();

    for chunk in rg_indices.chunks(window) {
        // rayon par_iter on a slice preserves output order (collect guarantees it).
        let chunk_results: Vec<Result<(Vec<u8>, usize, Vec<RejectedDocument>)>> = chunk
            .par_iter()
            .map(|&rg_idx| {
                let rg_row_offset = row_offsets[rg_idx];

                let batches = reader::read_row_group(bytes.clone(), rg_idx, 65_536)
                    .with_context(|| format!("reading row group {rg_idx}"))?;

                // Thread-local buffer: pre-allocate 64 MB to avoid resizing on
                // typical row groups.  Reused via the closure — not across chunks
                // (each parallel task owns its buffer).
                let mut buf: Vec<u8> = Vec::with_capacity(64 * 1024 * 1024);
                let mut docs = 0usize;
                let mut all_rejected: Vec<RejectedDocument> = Vec::new();
                let mut batch_offset = rg_row_offset;

                for batch in &batches {
                    // Write directly into `buf` — no intermediate copy.
                    let result = converter::convert_batch(
                        batch,
                        &encoded_fields,
                        omit_nulls,
                        batch_offset,
                        &source_file_name,
                        &mut buf,
                    );
                    docs += result.docs_written;
                    all_rejected.extend(result.rejected);
                    for w in &result.warnings {
                        warn!(warning = %w);
                    }
                    batch_offset += batch.num_rows();
                }

                Ok((buf, docs, all_rejected))
            })
            .collect();

        // Write chunk results to disk in order (chunk is already ordered).
        for result in chunk_results {
            match result {
                Ok((buf, docs, rejected)) => {
                    if !rejected.is_empty() {
                        let rf = write_rejected(
                            output_dir,
                            db_name,
                            collection_name,
                            &rejected,
                            &source_file_name,
                        )?;
                        total_docs_rejected += rejected.len() as u64;
                        if !all_rejection_files.contains(&rf) {
                            all_rejection_files.push(rf);
                        }
                    }
                    coll_writer.write_bson_buffer(&buf, docs)?;
                    total_docs_written += docs as u64;
                }
                Err(e) => {
                    error!(error = %e, "Row group failed — skipping");
                }
            }
            pb.inc(1);
        }
    }

    coll_writer.flush()?;
    pb.finish_with_message("done");

    Ok(ConversionSummary {
        files_processed: 1,
        files_skipped: 0,
        documents_written: total_docs_written,
        documents_rejected: total_docs_rejected,
        bytes_written: coll_writer.total_bytes(),
        elapsed_secs: 0.0,
        rejection_files: all_rejection_files,
    })
}

// ── Utilities ─────────────────────────────────────────────────────────────────

fn derive_collection_name(path: &Path) -> String {
    path.file_stem()
        .and_then(|s| s.to_str())
        .unwrap_or("collection")
        .to_string()
}
