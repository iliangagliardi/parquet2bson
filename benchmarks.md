# Benchmarking Guide

## 1. Compile for Release

Always benchmark the release build with native CPU optimizations:

```bash
RUSTFLAGS="-C target-cpu=native" cargo build --release
```

Verify optimizations are active:

```bash
# Check LTO and codegen-units (should show fat LTO)
cargo build --release --verbose 2>&1 | grep -E "lto|codegen"
```

## 2. Generate Test Data

Install Python dependencies:

```bash
pip install pyarrow faker numpy click
```

### Scale ladder

```bash
# 100K rows — quick sanity check
python generate_test_data.py --rows 100000 --profile simple --output bench_100k.parquet

# 1M rows — baseline benchmark
python generate_test_data.py --rows 1000000 --profile simple --output bench_1m.parquet

# 10M rows — medium scale
python generate_test_data.py --rows 10000000 --profile simple --output bench_10m.parquet

# 100M rows — large scale (requires ~20 GB disk)
python generate_test_data.py --rows 100000000 --profile simple --output bench_100m.parquet

# Mixed schema (more realistic)
python generate_test_data.py --rows 1000000 --profile mixed --output bench_mixed.parquet

# Wide columns (transposition stress)
python generate_test_data.py --rows 500000 --profile wide --output bench_wide.parquet
```

## 3. Run the Converter and Measure

### Wall-clock time + throughput (macOS/Linux)

```bash
time ./target/release/parquet2bson \
  -d benchdb \
  -o /tmp/bson_bench \
  -t $(nproc) \
  bench_1m.parquet
```

The summary printed at the end shows docs/sec and MB/s directly.

### Peak RSS (macOS)

```bash
/usr/bin/time -l ./target/release/parquet2bson \
  -d benchdb -o /tmp/bson_bench bench_1m.parquet 2>&1 | grep "maximum resident"
```

### Peak RSS (Linux)

```bash
/usr/bin/time -v ./target/release/parquet2bson \
  -d benchdb -o /tmp/bson_bench bench_1m.parquet 2>&1 | grep "Maximum resident"
```

### Full benchmark script

```bash
#!/usr/bin/env bash
set -euo pipefail

BINARY="./target/release/parquet2bson"
OUTPUT="/tmp/bson_bench"

for FILE in bench_100k.parquet bench_1m.parquet bench_10m.parquet; do
  echo "=== $FILE ==="
  rm -rf "$OUTPUT"
  /usr/bin/time -l "$BINARY" -d benchdb -o "$OUTPUT" "$FILE" 2>&1
  echo ""
done
```

## 4. Profile on Linux (perf)

### CPU hotspots

```bash
perf record -g --call-graph dwarf \
  ./target/release/parquet2bson -d benchdb -o /tmp/bson_bench bench_1m.parquet

perf report --stdio | head -60
```

### Flame graph (requires FlameGraph scripts)

```bash
git clone https://github.com/brendangregg/FlameGraph /tmp/flamegraph

perf record -F 99 -g \
  ./target/release/parquet2bson -d benchdb -o /tmp/bson_bench bench_10m.parquet

perf script | /tmp/flamegraph/stackcollapse-perf.pl | \
  /tmp/flamegraph/flamegraph.pl > flamegraph.svg

open flamegraph.svg
```

### Cache misses (the transposition hot path)

```bash
perf stat -e cache-misses,cache-references,cycles,instructions \
  ./target/release/parquet2bson -d benchdb -o /tmp/bson_bench bench_wide.parquet
```

## 5. Profile on macOS (Instruments)

```bash
# Record CPU time profile
xcrun xctrace record --template "CPU Profiler" \
  --launch -- ./target/release/parquet2bson \
  -d benchdb -o /tmp/bson_bench bench_1m.parquet

# Open in Instruments
open *.trace
```

Alternatively, use `sample` for a quick profile:

```bash
./target/release/parquet2bson -d benchdb -o /tmp/bson_bench bench_10m.parquet &
PID=$!
sample $PID 10 -file profile.txt
wait $PID
cat profile.txt | head -80
```

## 6. Expected Throughput Targets

| Profile | Rows | Expected docs/sec | Expected MB/s |
|---|---|---|---|
| simple | 1M | ≥ 500,000 | ≥ 150 |
| simple | 10M | ≥ 500,000 | ≥ 150 |
| mixed | 1M | ≥ 200,000 | ≥ 80 |
| wide (200 cols) | 500K | ≥ 100,000 | ≥ 200 |

These are measured on a modern 8-core machine with NVMe SSD. NUMA, HDD, or network-mounted storage will lower throughput.

## 7. Comparison Baselines

### PyArrow direct (Python reference)

```bash
pip install pyarrow pymongo
python - <<'EOF'
import time, pyarrow.parquet as pq, bson

t0 = time.time()
table = pq.read_table("bench_1m.parquet")
rows = table.to_pylist()
with open("/tmp/ref_output.bson", "wb") as f:
    for row in rows:
        f.write(bson.encode(row))
elapsed = time.time() - t0
print(f"Python/PyArrow: {len(rows)/elapsed:.0f} docs/sec in {elapsed:.1f}s")
EOF
```

### mongoimport (JSON round-trip — intentionally slower)

```bash
python - <<'EOF'
import pyarrow.parquet as pq, json
table = pq.read_table("bench_1m.parquet")
with open("/tmp/bench.jsonl", "w") as f:
    for row in table.to_pylist():
        f.write(json.dumps(row, default=str) + "\n")
EOF

time mongoimport --uri="mongodb://localhost:27017" \
  --db benchdb --collection bench_import \
  --type json --file /tmp/bench.jsonl
```

The `parquet2bson` + `mongorestore` pipeline should be **5–20× faster** than `mongoimport` with JSON because:
1. No JSON serialization/deserialization overhead.
2. `mongorestore` uses bulk insert internals unavailable to `mongoimport`.
3. Parallel row-group decoding in Rust vs. single-threaded Python.

## 8. Tuning Tips

| Symptom | Likely cause | Fix |
|---|---|---|
| Low docs/sec on large files | Not enough parallelism | Increase `-t` |
| High RSS / OOM | Large row groups | Use `--memory-limit` to trigger flush |
| Slow writes | Small I/O buffer | BufWriter is 4 MB; check disk bandwidth |
| Many rejected docs | Fat string columns | Check `--profile fat`; review source data |
| Progress bar missing | Not a TTY | Expected; `indicatif` auto-disables |
