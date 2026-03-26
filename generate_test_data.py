#!/usr/bin/env python3
"""
generate_test_data.py — Generate synthetic Parquet files for benchmarking
and correctness testing of parquet2bson.

Usage:
    python generate_test_data.py --profile mixed --rows 1000000 --output test_data.parquet
"""

import math
import os
import random
import struct
import time
import uuid
from decimal import Decimal

import click
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from faker import Faker

fake = Faker()


# ── Schema profiles ────────────────────────────────────────────────────────────

def make_simple_batch(n: int, rng: np.random.Generator, null_pct: float) -> pa.RecordBatch:
    """Baseline schema for correctness testing."""
    def nullify(arr):
        mask = rng.random(n) < null_pct
        return pa.array(arr, mask=pa.array(mask.tolist()))

    ids = pa.array(range(n), type=pa.int64())
    names = nullify([fake.name() for _ in range(n)])
    emails = nullify([fake.email() for _ in range(n)])
    ages = nullify(rng.integers(18, 99, size=n).tolist())
    balances = nullify(np.round(rng.uniform(-10000, 100000, n), 2).tolist())
    is_active = nullify(rng.integers(0, 2, size=n).astype(bool).tolist())

    base_ts = int(time.mktime(time.strptime("2020-01-01", "%Y-%m-%d"))) * 1000
    end_ts = int(time.mktime(time.strptime("2025-12-31", "%Y-%m-%d"))) * 1000
    created_at = nullify(rng.integers(base_ts, end_ts, size=n).tolist())

    schema = pa.schema([
        pa.field("id", pa.int64(), nullable=False),
        pa.field("name", pa.utf8()),
        pa.field("email", pa.utf8()),
        pa.field("age", pa.int32()),
        pa.field("balance", pa.float64()),
        pa.field("is_active", pa.bool_()),
        pa.field("created_at", pa.timestamp("ms")),
    ])

    return pa.record_batch([
        ids, names, emails,
        pa.array([a if a is not None else None for a in ages.to_pylist()], type=pa.int32()),
        balances, is_active,
        pa.array(created_at.to_pylist(), type=pa.timestamp("ms")),
    ], schema=schema)


def make_mixed_batch(n: int, rng: np.random.Generator, null_pct: float) -> pa.RecordBatch:
    """Exercises the full type mapping table."""
    def nullify(arr, t=None):
        mask = rng.random(n) < null_pct
        if t is not None:
            return pa.array(arr, type=t, mask=pa.array(mask.tolist()))
        return pa.array(arr, mask=pa.array(mask.tolist()))

    ids = pa.array(range(n), type=pa.int64())
    names = nullify([fake.name() for _ in range(n)])
    emails = nullify([fake.email() for _ in range(n)])
    ages = pa.array(rng.integers(18, 99, size=n).tolist(), type=pa.int32())
    balances = nullify(np.round(rng.uniform(-10000, 100000, n), 2).tolist())
    is_active = nullify(rng.integers(0, 2, size=n).astype(bool).tolist())

    base_ts = int(time.mktime(time.strptime("2020-01-01", "%Y-%m-%d"))) * 1000
    end_ts = int(time.mktime(time.strptime("2025-12-31", "%Y-%m-%d"))) * 1000
    created_at = pa.array(rng.integers(base_ts, end_ts, size=n).tolist(), type=pa.timestamp("ms"))

    # LIST<UTF8>
    tag_pool = ["sports", "tech", "music", "food", "travel", "art", "science", "gaming"]
    tags_list = [
        random.sample(tag_pool, k=rng.integers(0, 6))
        for _ in range(n)
    ]
    tags = pa.array(tags_list, type=pa.list_(pa.utf8()))

    # MAP<UTF8, UTF8>
    meta_list = [
        {fake.word(): fake.word() for _ in range(rng.integers(0, 4))}
        for _ in range(n)
    ]
    metadata_col = pa.array(
        [list(d.items()) for d in meta_list],
        type=pa.map_(pa.utf8(), pa.utf8()),
    )

    # STRUCT{street, city, zip, country}
    address_type = pa.struct([
        pa.field("street", pa.utf8()),
        pa.field("city", pa.utf8()),
        pa.field("zip", pa.utf8()),
        pa.field("country", pa.utf8()),
    ])
    addresses = pa.array([
        {"street": fake.street_address(), "city": fake.city(),
         "zip": fake.postcode(), "country": fake.country_code()}
        for _ in range(n)
    ], type=address_type)

    # BINARY (1-4 KB)
    avatars = pa.array([
        rng.bytes(rng.integers(1024, 4097))
        for _ in range(n)
    ], type=pa.binary())

    # DECIMAL128(18,4)
    scores_raw = np.round(rng.uniform(0, 1e14, n), 4)
    scores = pa.array(
        [Decimal(str(v)).quantize(Decimal("0.0001")) for v in scores_raw],
        type=pa.decimal128(18, 4)
    )

    # UUID (FixedSizeBinary(16))
    uuids = pa.array(
        [uuid.uuid4().bytes for _ in range(n)],
        type=pa.binary(16)
    )

    schema = pa.schema([
        pa.field("id", pa.int64(), nullable=False),
        pa.field("name", pa.utf8()),
        pa.field("email", pa.utf8()),
        pa.field("age", pa.int32()),
        pa.field("balance", pa.float64()),
        pa.field("is_active", pa.bool_()),
        pa.field("created_at", pa.timestamp("ms")),
        pa.field("tags", pa.list_(pa.utf8())),
        pa.field("metadata", pa.map_(pa.utf8(), pa.utf8())),
        pa.field("address", address_type),
        pa.field("avatar", pa.binary()),
        pa.field("score", pa.decimal128(18, 4)),
        pa.field("uuid", pa.binary(16)),
    ])

    return pa.record_batch([
        ids, names, emails, ages, balances, is_active, created_at,
        tags, metadata_col, addresses, avatars, scores, uuids,
    ], schema=schema)


def make_wide_batch(n: int, rng: np.random.Generator, null_pct: float) -> pa.RecordBatch:
    """200 columns: stress test for transposition hot path."""
    arrays = []
    fields = []

    for i in range(50):
        col = pa.array(rng.integers(-2**31, 2**31, size=n).tolist(), type=pa.int64())
        arrays.append(col)
        fields.append(pa.field(f"int_col_{i:03d}", pa.int64()))

    for i in range(50):
        length = rng.integers(10, 501)
        col = pa.array([fake.pystr(min_chars=10, max_chars=500) for _ in range(n)])
        arrays.append(col)
        fields.append(pa.field(f"str_col_{i:03d}", pa.utf8()))

    for i in range(50):
        col = pa.array(rng.uniform(-1e9, 1e9, size=n).tolist(), type=pa.float64())
        arrays.append(col)
        fields.append(pa.field(f"dbl_col_{i:03d}", pa.float64()))

    for i in range(50):
        col = pa.array(rng.integers(0, 2, size=n).astype(bool).tolist(), type=pa.bool_())
        arrays.append(col)
        fields.append(pa.field(f"bool_col_{i:03d}", pa.bool_()))

    return pa.record_batch(arrays, schema=pa.schema(fields))


def make_fat_batch(n: int, rng: np.random.Generator, null_pct: float) -> pa.RecordBatch:
    """10 columns with large UTF8 strings: stress test for 16MB guard."""
    arrays = []
    fields = []

    for i in range(10):
        col = pa.array([
            fake.pystr(min_chars=1024, max_chars=min(102400, 10000))
            for _ in range(n)
        ])
        arrays.append(col)
        fields.append(pa.field(f"large_text_{i}", pa.utf8()))

    return pa.record_batch(arrays, schema=pa.schema(fields))


PROFILES = {
    "simple": make_simple_batch,
    "mixed": make_mixed_batch,
    "wide": make_wide_batch,
    "fat": make_fat_batch,
}

COMPRESSIONS = {
    "none": "NONE",
    "snappy": "SNAPPY",
    "gzip": "GZIP",
    "zstd": "ZSTD",
}


# ── CLI ────────────────────────────────────────────────────────────────────────

@click.command()
@click.option("--rows", default=1_000_000, show_default=True, help="Number of rows to generate")
@click.option("--row-groups", default=0, show_default=True, help="Row groups (0 = auto ~100K rows each)")
@click.option("--output", default="./test_data.parquet", show_default=True, help="Output .parquet path")
@click.option("--profile", default="mixed", type=click.Choice(list(PROFILES.keys())), show_default=True)
@click.option("--null-pct", default=0.05, show_default=True, help="Fraction of values that should be null")
@click.option("--seed", default=42, show_default=True, help="Random seed")
@click.option("--compression", default="snappy", type=click.Choice(list(COMPRESSIONS.keys())), show_default=True)
def main(rows, row_groups, output, profile, null_pct, seed, compression):
    """Generate synthetic Parquet files for parquet2bson benchmarking."""
    rng = np.random.default_rng(seed)
    random.seed(seed)
    Faker.seed(seed)

    rows_per_rg = 100_000
    if row_groups == 0:
        row_groups = max(1, math.ceil(rows / rows_per_rg))
    else:
        rows_per_rg = math.ceil(rows / row_groups)

    batch_fn = PROFILES[profile]
    compression_str = COMPRESSIONS[compression]

    click.echo(f"Generating {rows:,} rows | profile={profile} | row_groups={row_groups} | compression={compression}")

    start = time.time()
    writer = None
    rows_written = 0

    for rg_idx in range(row_groups):
        n = min(rows_per_rg, rows - rows_written)
        if n <= 0:
            break
        batch = batch_fn(n, rng, null_pct)
        table = pa.Table.from_batches([batch])

        if writer is None:
            writer = pq.ParquetWriter(output, table.schema, compression=compression_str)

        writer.write_table(table, row_group_size=n)
        rows_written += n
        click.echo(f"  Row group {rg_idx + 1}/{row_groups}: {n:,} rows written", err=True)

    if writer:
        writer.close()

    elapsed = time.time() - start
    file_size = os.path.getsize(output)

    click.echo(f"\n=== Generation Summary ===")
    click.echo(f"Output:           {output}")
    click.echo(f"Rows written:     {rows_written:,}")
    click.echo(f"Row groups:       {row_groups}")
    click.echo(f"File size:        {file_size / 1_048_576:.1f} MB")
    click.echo(f"Compression:      {compression}")
    if rows_written > 0:
        raw_estimate = rows_written * 200  # rough bytes/row estimate
        click.echo(f"Compression ratio: ~{raw_estimate / file_size:.1f}x (estimated)")
    click.echo(f"Elapsed:          {elapsed:.1f}s")


if __name__ == "__main__":
    main()
