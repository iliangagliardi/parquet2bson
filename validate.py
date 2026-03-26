#!/usr/bin/env python3
"""
validate.py — Spot-check validation script for parquet2bson output.

Reads the first N documents from a .bson file and compares them against
the source .parquet file. Reports field-name, type, and value mismatches.

Usage:
    python validate.py --bson ./bson_output/mydb/customers.bson \
                       --parquet ./customers.parquet \
                       --rows 100
"""

import struct
import sys
from pathlib import Path
from typing import Any, Generator

import click
import pyarrow.parquet as pq

try:
    import bson
    _BSON_AVAILABLE = True
except ImportError:
    _BSON_AVAILABLE = False

try:
    from rich.console import Console
    from rich.table import Table
    from rich import print as rprint
    _RICH = True
    console = Console()
except ImportError:
    _RICH = False
    console = None


# ── BSON reader ───────────────────────────────────────────────────────────────

def read_bson_docs(path: str, limit: int) -> Generator[dict, None, None]:
    """Yield up to `limit` BSON documents from a raw .bson file."""
    with open(path, "rb") as f:
        count = 0
        while count < limit:
            size_bytes = f.read(4)
            if len(size_bytes) < 4:
                break
            doc_size = struct.unpack("<i", size_bytes)[0]
            rest = f.read(doc_size - 4)
            if len(rest) < doc_size - 4:
                break
            raw = size_bytes + rest
            if _BSON_AVAILABLE:
                doc = bson.decode(raw)
            else:
                # Fallback: return raw bytes as dict with _raw key
                doc = {"_raw_bson": raw.hex()}
            yield doc
            count += 1


# ── Parquet reader ────────────────────────────────────────────────────────────

def read_parquet_rows(path: str, limit: int) -> list[dict]:
    """Read the first `limit` rows from a Parquet file as dicts."""
    table = pq.read_table(path).slice(0, limit)
    rows = table.to_pylist()
    return rows


# ── Comparison logic ──────────────────────────────────────────────────────────

def normalize_value(v: Any) -> Any:
    """Normalize values for comparison (e.g. datetime, bytes)."""
    import datetime
    if isinstance(v, bytes):
        return v  # compare bytes directly
    if isinstance(v, datetime.datetime):
        return int(v.timestamp() * 1000)  # compare as ms epoch
    if isinstance(v, float):
        return round(v, 6)
    return v


def compare_docs(bson_doc: dict, parquet_row: dict, row_idx: int) -> list[dict]:
    """Compare a BSON document against a Parquet row. Return list of mismatches."""
    mismatches = []

    all_keys = set(parquet_row.keys())

    for key in all_keys:
        pq_val = parquet_row.get(key)
        bson_val = bson_doc.get(key)

        if pq_val is None and bson_val is None:
            continue
        if pq_val is None and bson_val is not None:
            mismatches.append({
                "row": row_idx, "field": key,
                "issue": "present in BSON but null in Parquet",
                "bson": repr(bson_val), "parquet": "NULL",
            })
            continue
        if pq_val is not None and bson_val is None:
            mismatches.append({
                "row": row_idx, "field": key,
                "issue": "missing from BSON (null/omitted) but set in Parquet",
                "bson": "NULL/MISSING", "parquet": repr(pq_val),
            })
            continue

        norm_pq = normalize_value(pq_val)
        norm_bson = normalize_value(bson_val)

        if type(norm_pq) != type(norm_bson):
            mismatches.append({
                "row": row_idx, "field": key,
                "issue": f"type mismatch: parquet={type(pq_val).__name__} bson={type(bson_val).__name__}",
                "bson": repr(bson_val), "parquet": repr(pq_val),
            })
        elif norm_pq != norm_bson:
            mismatches.append({
                "row": row_idx, "field": key,
                "issue": "value mismatch",
                "bson": repr(bson_val), "parquet": repr(pq_val),
            })

    return mismatches


# ── CLI ────────────────────────────────────────────────────────────────────────

@click.command()
@click.option("--bson", required=True, help="Path to the .bson file to validate")
@click.option("--parquet", required=True, help="Path to the source .parquet file")
@click.option("--rows", default=100, show_default=True, help="Number of rows to compare")
@click.option("--fail-fast", is_flag=True, default=False, help="Stop at first mismatch")
def main(bson, parquet, rows, fail_fast):
    """Validate parquet2bson output against the source Parquet file."""
    if not _BSON_AVAILABLE:
        click.echo("WARNING: pymongo not installed. Install with: pip install pymongo")
        click.echo("Falling back to raw BSON hex output (limited validation).\n")

    click.echo(f"Comparing first {rows} documents:")
    click.echo(f"  BSON:    {bson}")
    click.echo(f"  Parquet: {parquet}\n")

    bson_docs = list(read_bson_docs(bson, rows))
    parquet_rows = read_parquet_rows(parquet, rows)

    actual_rows = min(len(bson_docs), len(parquet_rows))
    if actual_rows == 0:
        click.echo("No rows to compare.")
        sys.exit(0)

    click.echo(f"Comparing {actual_rows} rows...\n")

    all_mismatches = []
    for i in range(actual_rows):
        mismatches = compare_docs(bson_docs[i], parquet_rows[i], i)
        all_mismatches.extend(mismatches)
        if fail_fast and mismatches:
            break

    if not all_mismatches:
        click.echo(f"✓ All {actual_rows} documents match.")
        sys.exit(0)

    click.echo(f"✗ Found {len(all_mismatches)} mismatch(es):\n")

    if _RICH:
        table = Table(title="Validation Mismatches", show_lines=True)
        table.add_column("Row", style="cyan", no_wrap=True)
        table.add_column("Field", style="magenta")
        table.add_column("Issue", style="red")
        table.add_column("BSON Value", style="yellow", max_width=40)
        table.add_column("Parquet Value", style="green", max_width=40)
        for m in all_mismatches:
            table.add_row(str(m["row"]), m["field"], m["issue"], m["bson"], m["parquet"])
        console.print(table)
    else:
        for m in all_mismatches:
            print(f"Row {m['row']} | {m['field']}: {m['issue']}")
            print(f"  BSON:    {m['bson']}")
            print(f"  Parquet: {m['parquet']}")

    sys.exit(1)


if __name__ == "__main__":
    main()
