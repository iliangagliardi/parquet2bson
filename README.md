# parquet2bson

High-performance Parquet → BSON converter designed for maximum-speed ingestion
into MongoDB via `mongorestore`.

---

## How it works

### The two-step ingestion pipeline

```
.parquet files  ──►  parquet2bson (this tool)  ──►  .bson files  ──►  mongorestore  ──►  MongoDB
```

The Rust application only writes files — it never touches the network.
`mongorestore` handles the actual database insertion, using its own
multi-threaded bulk-insert engine.

### Why Parquet → BSON is hard to do fast

Parquet is **columnar**: all values for column A are stored together, then all
values for column B, and so on. BSON is **row-oriented**: every field of a
document is stored together. Converting between the two formats is a matrix
transposition — one of the most cache-unfriendly operations possible if done
naively.

On top of that, most BSON libraries work by building an intermediate in-memory
document object (a HashMap) for each row and then serializing it. For 100 million
rows that means 100 million HashMap allocations, 100 million HashMap
tear-downs, and a full serde serialization pass on each one.

parquet2bson eliminates all of that.

---

## Architecture

### 1. File loading — one read, zero copies

The Parquet file is loaded into memory exactly **once** using `std::fs::read`
into a `bytes::Bytes` buffer. `bytes::Bytes` is reference-counted (Arc-based),
so cloning it to pass to a worker thread costs a single atomic increment — not a
memory copy. Every worker that needs to decode a row group receives the same
underlying bytes at zero cost.

### 2. Schema pre-computation — per-file, not per-row

Before any rows are processed, the Arrow schema is walked once and a
`Vec<EncodedField>` is built. Each `EncodedField` pre-encodes:

- The **BSON type byte** for the field's type (e.g. `0x10` for Int32)
- The **field name as a null-terminated C-string** (BSON wire format)
- A ready-to-write **value header** `[type_byte][name\0]`
- A ready-to-write **null header** `[0x0A][name\0]` (0x0A = BSON Null)
- The **column index** in the RecordBatch (looked up once via `Schema::index_of`)

In the inner loop these pre-encoded byte slices are written directly into the
output buffer with a single `extend_from_slice` — no string formatting, no
HashMap key hashing, no memory allocation.

### 3. Raw BSON serialization — no intermediate objects

The converter writes the BSON wire format directly into a `Vec<u8>`:

```
Document:  [4-byte LE length] [field...] [0x00]
Field:     [type_byte] [name\0] [value_bytes]
String:    [4-byte LE length+1] [utf8_bytes] [0x00]
Binary:    [4-byte LE length] [subtype_byte] [bytes]
Int32:     [4 bytes LE]
Int64:     [8 bytes LE]
Double:    [8 bytes LE IEEE 754]
DateTime:  [8 bytes LE milliseconds since Unix epoch]
Array:     nested document with "0","1","2",... keys
```

The document length is written as a 4-byte placeholder at the start, then
patched in-place after all fields are written. No temporary objects, no serde,
no HashMap. The only type that still uses the `bson` crate is `Decimal128`,
which requires IEEE 754 decimal128 encoding.

### 4. Bounded parallel row-group processing

A single large Parquet file is divided into Row Groups (typically 100K–500K rows
each). parquet2bson processes them in parallel using a **sliding window** of
`num_threads` row groups at a time:

```
Row Groups:  [RG0] [RG1] [RG2] [RG3] [RG4] [RG5] ...
              └──────────────┘         └──────────── ...
              Window 1 (parallel)      Window 2 (parallel)
                      │
                      ▼ write in order, free memory, advance
```

Each worker in a window:
1. Clones the shared `Bytes` handle (O(1))
2. Decodes its row group into Arrow columnar buffers
3. Transposes rows into raw BSON into a **thread-local** `Vec<u8>` — zero lock
   contention
4. Returns the buffer to the main thread

The main thread writes each buffer to disk immediately in row-group order and
drops it before the next window starts. Peak memory is bounded to
`num_threads × (one Arrow row group + one BSON buffer)` regardless of file size.

This is what allows a 100M-row file to complete without OOM.

### 5. jemalloc — per-thread memory arenas

The system allocator (`glibc malloc`) uses global locks that serialize under
thread contention. When 8+ threads are simultaneously allocating and freeing BSON
buffers, this becomes a bottleneck.

parquet2bson replaces the global allocator with **jemalloc**, which maintains
per-thread arenas. Each rayon worker thread gets its own memory pool with no
cross-thread synchronisation on the allocation hot path. This typically yields
a 20–40% throughput improvement on parallel workloads.

### 6. Container-aware threading

Thread count is determined via `std::thread::available_parallelism()`, which on
Linux reads the cgroup CPU quota (`cpu.cfs_quota_us` / `cpu.max`). Inside a
Kubernetes pod with a CPU limit of `4.0`, the tool automatically uses 4 threads
— not the 64 logical cores of the underlying host node.

### Full data flow

```
Parquet file (mmap-style Bytes)
        │
        │  Schema analysis (once per file)
        │  → EncodedField[]: pre-encoded headers + column indices
        │
        ▼
┌─────────────────────────────────────────┐
│  Sliding window: num_threads row groups │
│  ┌──────────┐ ┌──────────┐ ┌─────────┐ │
│  │ Thread 0 │ │ Thread 1 │ │Thread N │ │
│  │          │ │          │ │         │ │
│  │ decode   │ │ decode   │ │ decode  │ │
│  │ Arrow RG │ │ Arrow RG │ │Arrow RG │ │
│  │    ↓     │ │    ↓     │ │   ↓     │ │
│  │ write    │ │ write    │ │ write   │ │
│  │ raw BSON │ │ raw BSON │ │raw BSON │ │
│  │ Vec<u8>  │ │ Vec<u8>  │ │Vec<u8>  │ │
│  └──────────┘ └──────────┘ └─────────┘ │
└──────────────────┬──────────────────────┘
                   │ collect in order
                   ▼
        BufWriter<File> (4 MB kernel buffer)
                   │
                   ▼
        <output_dir>/<db>/<collection>.bson
```

---

## Build

### Prerequisites

- Rust stable toolchain (≥ 1.75): https://rustup.rs

```bash
curl --proto '=https' --tlsv1.2 -sSf https://sh.rustup.rs | sh
```

### Release build (recommended)

```bash
RUSTFLAGS="-C target-cpu=native" cargo build --release
```

`-C target-cpu=native` enables AVX2/NEON SIMD, auto-vectorisation of the
`extend_from_slice` inner loops, and optimal branch layout for the host CPU.
The binary will be at `target/release/parquet2bson`.

### Debug build

```bash
cargo build
```

---

## Usage

### Convert a single file

```bash
parquet2bson -d mydb -c customers ./data/customers.parquet
```

### Convert a directory

```bash
parquet2bson -d mydb ./data/parquet_files/ -o ./bson_output/
```

### Recursive directory traversal

```bash
parquet2bson -d mydb --recursive ./data/ -o ./bson_output/
```

### Dry run — inspect schema without writing files

```bash
parquet2bson --dry-run -d mydb ./data/customers.parquet
```

### Omit null fields to reduce document size

```bash
parquet2bson -d mydb --omit-nulls ./data/customers.parquet
```

### Override thread count (useful to match pod CPU limits explicitly)

```bash
parquet2bson -d mydb -t 4 ./data/large.parquet
```

### Full option reference

```
parquet2bson [OPTIONS] <INPUT>

Arguments:
  <INPUT>                    Path to a .parquet file or directory

Options:
  -o, --output <DIR>         Output directory [default: ./bson_output]
  -d, --database <NAME>      Target MongoDB database name [required]
  -c, --collection <NAME>    Collection name [default: filename stem]
      --omit-nulls           Omit null fields instead of writing BSON Null
  -t, --threads <N>          Worker threads [default: available_parallelism()]
      --memory-limit <MB>    Soft RSS cap in MB (0 = unlimited)
      --recursive            Recurse into subdirectories
      --dry-run              Schema check only, no file output
  -v, --verbose              More verbose output (-vv DEBUG, -vvv TRACE)
  -h, --help                 Print help
  -V, --version              Print version
```

---

## Type mapping

| Arrow / Parquet type | BSON type | Notes |
|---|---|---|
| BOOLEAN | Boolean | |
| INT8 / INT16 / INT32 | Int32 | |
| INT64 / UINT32 / UINT64 | Int64 | |
| FLOAT16 / FLOAT32 / FLOAT64 | Double | upcast to f64 |
| UTF8 / LargeUtf8 | String | zero-copy from Arrow buffer |
| BINARY / LargeBinary / FixedSizeBinary | Binary (subtype 0x00) | |
| FixedSizeBinary(16) | Binary (subtype 0x04) | UUID |
| DATE32 / DATE64 | DateTime | converted to ms since epoch |
| TIMESTAMP (ms / us / ns / s) | DateTime | truncated to ms |
| DECIMAL128 / DECIMAL256 | Decimal128 | IEEE 754 decimal128 |
| LIST / LargeList | Array | recursive element conversion |
| MAP | Document | keys must be strings |
| STRUCT | Document | nested sub-document |
| Unsupported | *(skipped)* | warning logged, column omitted |

---

## Output layout

`mongorestore` expects this directory structure:

```
bson_output/
└── mydb/
    ├── customers.bson
    └── orders.bson
```

Each collection is always a **single `.bson` file** regardless of its size.
MongoDB imposes no per-file limit — only the 16 MB per-document limit applies.
Splitting files (as mongodump does) would cause `mongorestore` to treat each
chunk as a separate collection.

---

## Ingestion with mongorestore

```bash
MONGO_URI="mongodb://localhost:27017" \
BSON_DIR="./bson_output" \
./ingest.sh
```

Or directly:

```bash
mongorestore \
  --uri="mongodb://localhost:27017" \
  --dir="./bson_output" \
  --numInsertionWorkersPerCollection=8 \
  --bypassDocumentValidation \
  --noIndexRestore \
  --drop
```

---

## Error handling

| Condition | Behaviour | Exit code |
|---|---|---|
| File not found / unreadable | Log error, skip file, continue | 1 |
| Corrupt Parquet | Log error, skip file, continue | 1 |
| Unsupported column type | Log warning, skip column, continue | 0 |
| Document > 16 MB | Write to `<collection>.rejected.jsonl`, continue | 0 |
| Output directory not writable | Fail immediately | 2 |
| Row group decode failure | Log error, skip row group, continue | 1 |

---

## Test data generation

```bash
pip install pyarrow faker numpy click

# 1M rows, exercises the full type mapping table
python generate_test_data.py --rows 1000000 --profile mixed

# 10M rows, simple schema (baseline throughput benchmark)
python generate_test_data.py --rows 10000000 --profile simple --output big_test.parquet

# 200-column wide schema (transposition stress test)
python generate_test_data.py --rows 500000 --profile wide

# Large string fields (16 MB document guard test)
python generate_test_data.py --rows 1000 --profile fat
```

---

## Validation

```bash
pip install pymongo pyarrow rich

python validate.py \
  --bson ./bson_output/mydb/test_data.bson \
  --parquet ./test_data.parquet \
  --rows 500
```

---

## License

MIT
