#!/usr/bin/env python3
"""
generate_NormalizedRemediations.py — Generate synthetic Parquet data matching
the NormalizedRemediations schema for benchmarking and testing parquet2bson.

Usage:
    python generate_NormalizedRemediations.py --rows 100000 --output remediations.parquet
"""

import math
import os
import random
import time
from decimal import Decimal

import click
import numpy as np
import pyarrow as pa
import pyarrow.parquet as pq
from faker import Faker

fake = Faker()

# ── Schema definition ──────────────────────────────────────────────────────────

REMEDIATION_TYPES = ["patch", "configuration", "workaround", "accept_risk", "vendor_fix"]
FINDING_CATEGORIES = ["vulnerability", "misconfiguration", "exposed_secret", "compliance", "malware"]
ATTACK_VECTORS = ["NETWORK", "ADJACENT", "LOCAL", "PHYSICAL"]
INTEGRATION_OBJECT_TYPES = ["host", "container", "image", "application", "cloud_resource"]
SOURCES = ["nvd", "github_advisory", "vendor", "internal", "crowdstrike", "tenable", "qualys"]
OWASP_CATEGORIES = [
    "A01:2021-Broken Access Control",
    "A02:2021-Cryptographic Failures",
    "A03:2021-Injection",
    "A04:2021-Insecure Design",
    "A05:2021-Security Misconfiguration",
    "A06:2021-Vulnerable and Outdated Components",
    "A07:2021-Identification and Authentication Failures",
    "A08:2021-Software and Data Integrity Failures",
    "A09:2021-Security Logging and Monitoring Failures",
    "A10:2021-Server-Side Request Forgery",
]
COMPLIANCE_FRAMEWORKS = [
    "CIS_Benchmark", "NIST_800-53", "PCI_DSS", "HIPAA", "SOC2", "ISO27001", "FedRAMP"
]
THREAT_ACTORS = ["APT28", "Lazarus", "Carbanak", "FIN7", "Sandworm", None, None, None]

# Arrow schema matching the image
def build_schema() -> pa.Schema:
    silk_metadata_type = pa.struct([
        pa.field("source_system", pa.utf8()),
        pa.field("ingestion_batch_id", pa.utf8()),
        pa.field("confidence_score", pa.float64()),
        pa.field("tags", pa.list_(pa.utf8())),
    ])

    combined_threat_intel_type = pa.struct([
        pa.field("threat_actor", pa.utf8()),
        pa.field("campaign", pa.utf8()),
        pa.field("confidence", pa.float64()),
        pa.field("first_seen", pa.timestamp("us", tz="UTC")),
    ])

    dep_vuln_inner_type = pa.struct([
        pa.field("package_name", pa.utf8()),
        pa.field("version", pa.utf8()),
        pa.field("cve_id", pa.utf8()),
        pa.field("fixed_version", pa.utf8()),
    ])

    remediation_syntax_type = pa.struct([
        pa.field("steps", pa.list_(pa.utf8())),
        pa.field("priority", pa.utf8()),
        pa.field("estimated_effort_hours", pa.float64()),
        pa.field("automation_available", pa.bool_()),
    ])

    vulnerability_type_metadata_type = pa.struct([
        pa.field("cwes", pa.list_(pa.utf8())),
        pa.field("max_open_cvss_score", pa.float64()),
        pa.field("max_open_epss_score", pa.float64()),
        pa.field("owasp_categories", pa.list_(pa.utf8())),
        pa.field("compliance_framework_failed_checks", pa.list_(pa.utf8())),
        pa.field("kev_exploit_exists", pa.bool_()),
        pa.field("combined_threat_intel", combined_threat_intel_type),
        pa.field("raw_software_name", pa.utf8()),
        pa.field("software_name", pa.utf8()),
        pa.field("is_package", pa.bool_()),
        pa.field("software_version", pa.utf8()),
        pa.field("raw_os_to_update", pa.utf8()),
        pa.field("os_to_update", pa.utf8()),
        pa.field("patch_year_month", pa.list_(pa.utf8())),
        pa.field("dependency_vulnerability", pa.list_(dep_vuln_inner_type)),
        pa.field("remediation_syntax", remediation_syntax_type),
    ])

    return pa.schema([
        pa.field("silk_created", pa.timestamp("us", tz="UTC")),
        pa.field("silk_updated", pa.timestamp("us", tz="UTC")),
        pa.field("tool_id", pa.utf8()),
        pa.field("integration_id", pa.int64()),
        pa.field("integration_object_id", pa.utf8()),
        pa.field("integration_object_type", pa.utf8()),
        pa.field("tool_created", pa.timestamp("us", tz="UTC")),
        pa.field("tool_updated", pa.timestamp("us", tz="UTC")),
        pa.field("tool_last_seen", pa.timestamp("us", tz="UTC")),
        pa.field("expired_date", pa.timestamp("us", tz="UTC"), nullable=True),
        pa.field("silk_metadata", silk_metadata_type),
        pa.field("raw_object_references", pa.list_(pa.utf8())),
        pa.field("source", pa.utf8()),
        pa.field("published_date", pa.timestamp("us", tz="UTC")),
        pa.field("tool_severity", pa.int64()),
        pa.field("remediation_type", pa.utf8()),
        pa.field("finding_category", pa.utf8()),
        pa.field("description", pa.utf8()),
        pa.field("vulnerability_type_metadata", vulnerability_type_metadata_type),
        pa.field("risk_score", pa.int64()),
        pa.field("attack_vector", pa.utf8()),
        pa.field("silk_id", pa.utf8()),
        pa.field("silk_last_ingested", pa.timestamp("us", tz="UTC")),
        pa.field("generated_silk_description", pa.utf8()),
    ])


# ── Row generation ─────────────────────────────────────────────────────────────

def rand_ts_us(rng: np.random.Generator, start_year: int = 2020, end_year: int = 2026) -> int:
    """Random microsecond timestamp between start_year and end_year."""
    lo = int(time.mktime(time.strptime(f"{start_year}-01-01", "%Y-%m-%d"))) * 1_000_000
    hi = int(time.mktime(time.strptime(f"{end_year}-01-01", "%Y-%m-%d"))) * 1_000_000
    return int(rng.integers(lo, hi))


def maybe_null(value, null_pct: float, rng: np.random.Generator):
    return None if rng.random() < null_pct else value


def make_batch(n: int, rng: np.random.Generator, null_pct: float) -> pa.RecordBatch:
    schema = build_schema()

    # ── Timestamps ──
    silk_created   = [rand_ts_us(rng) for _ in range(n)]
    silk_updated   = [c + int(rng.integers(0, 86_400_000_000)) for c in silk_created]
    tool_created   = [rand_ts_us(rng, 2019, 2025) for _ in range(n)]
    tool_updated   = [c + int(rng.integers(0, 86_400_000_000)) for c in tool_created]
    tool_last_seen = [c + int(rng.integers(0, 7 * 86_400_000_000)) for c in tool_updated]
    published_date = [rand_ts_us(rng, 2015, 2026) for _ in range(n)]
    silk_last_ingested = [rand_ts_us(rng, 2023, 2026) for _ in range(n)]
    expired_date   = [
        maybe_null(rand_ts_us(rng, 2024, 2027), 0.7, rng) for _ in range(n)
    ]

    # ── Simple scalar fields ──
    tool_ids              = [fake.uuid4() for _ in range(n)]
    integration_ids       = rng.integers(1, 10_000, size=n).tolist()
    integration_object_ids   = [fake.uuid4() for _ in range(n)]
    integration_object_types = [random.choice(INTEGRATION_OBJECT_TYPES) for _ in range(n)]
    sources               = [random.choice(SOURCES) for _ in range(n)]
    tool_severities       = rng.integers(1, 11, size=n).tolist()   # 1-10
    remediation_types     = [random.choice(REMEDIATION_TYPES) for _ in range(n)]
    finding_categories    = [random.choice(FINDING_CATEGORIES) for _ in range(n)]
    descriptions          = [fake.paragraph(nb_sentences=3) for _ in range(n)]
    risk_scores           = rng.integers(0, 101, size=n).tolist()  # 0-100
    attack_vectors        = [random.choice(ATTACK_VECTORS) for _ in range(n)]
    silk_ids              = [fake.uuid4() for _ in range(n)]
    generated_descs       = [fake.paragraph(nb_sentences=2) for _ in range(n)]

    # ── silk_metadata struct ──
    silk_metadata = [
        {
            "source_system": random.choice(SOURCES),
            "ingestion_batch_id": fake.uuid4(),
            "confidence_score": round(rng.uniform(0.5, 1.0), 4),
            "tags": random.sample(["critical", "high", "medium", "low", "zero-day",
                                   "exploited", "patched", "verified"], k=rng.integers(0, 4)),
        }
        for _ in range(n)
    ]

    # ── raw_object_references: list<string> ──
    raw_object_references = [
        [fake.uuid4() for _ in range(rng.integers(0, 5))]
        for _ in range(n)
    ]

    # ── vulnerability_type_metadata struct ──
    def make_vtm(i: int) -> dict:
        cwe_count = int(rng.integers(0, 4))
        cwes = [f"CWE-{rng.integers(1, 1000)}" for _ in range(cwe_count)]

        owasp = random.sample(OWASP_CATEGORIES, k=int(rng.integers(0, 4)))
        compliance = random.sample(COMPLIANCE_FRAMEWORKS, k=int(rng.integers(0, 4)))

        kev = bool(rng.random() < 0.1)

        actor = random.choice(THREAT_ACTORS)
        cti = {
            "threat_actor": actor,
            "campaign": fake.word() if actor else None,
            "confidence": round(rng.uniform(0.0, 1.0), 4) if actor else None,
            "first_seen": rand_ts_us(rng, 2018, 2026) if actor else None,
        }

        is_pkg = bool(rng.random() < 0.5)
        sw_name = fake.word() + "-" + fake.word()
        sw_ver  = f"{rng.integers(0,20)}.{rng.integers(0,20)}.{rng.integers(0,100)}"

        patch_ym = [
            f"{rng.integers(2020,2026)}-{rng.integers(1,13):02d}"
            for _ in range(rng.integers(0, 4))
        ]

        dep_count = int(rng.integers(0, 4))
        dep_vulns = [
            {
                "package_name": fake.word() + "-" + fake.word(),
                "version": f"{rng.integers(0,10)}.{rng.integers(0,20)}.{rng.integers(0,50)}",
                "cve_id": f"CVE-{rng.integers(2015,2026)}-{rng.integers(1000,99999)}",
                "fixed_version": f"{rng.integers(0,10)}.{rng.integers(0,20)}.{rng.integers(0,50)}",
            }
            for _ in range(dep_count)
        ]

        steps_count = int(rng.integers(1, 6))
        rem_syntax = {
            "steps": [fake.sentence() for _ in range(steps_count)],
            "priority": random.choice(["critical", "high", "medium", "low"]),
            "estimated_effort_hours": round(rng.uniform(0.5, 40.0), 1),
            "automation_available": bool(rng.random() < 0.4),
        }

        return {
            "cwes": cwes,
            "max_open_cvss_score": round(rng.uniform(0.0, 10.0), 1),
            "max_open_epss_score": round(rng.uniform(0.0, 1.0), 6),
            "owasp_categories": owasp,
            "compliance_framework_failed_checks": compliance,
            "kev_exploit_exists": kev,
            "combined_threat_intel": cti,
            "raw_software_name": sw_name,
            "software_name": sw_name.lower(),
            "is_package": is_pkg,
            "software_version": sw_ver,
            "raw_os_to_update": maybe_null(fake.word() + " " + sw_ver, 0.6, rng),
            "os_to_update": maybe_null(fake.word() + " " + sw_ver, 0.6, rng),
            "patch_year_month": patch_ym,
            "dependency_vulnerability": dep_vulns,
            "remediation_syntax": rem_syntax,
        }

    vulnerability_type_metadata = [make_vtm(i) for i in range(n)]

    # ── Assemble RecordBatch ──
    return pa.RecordBatch.from_pydict(
        {
            "silk_created":              pa.array(silk_created,   type=pa.timestamp("us", tz="UTC")),
            "silk_updated":              pa.array(silk_updated,   type=pa.timestamp("us", tz="UTC")),
            "tool_id":                   pa.array(tool_ids),
            "integration_id":            pa.array(integration_ids, type=pa.int64()),
            "integration_object_id":     pa.array(integration_object_ids),
            "integration_object_type":   pa.array(integration_object_types),
            "tool_created":              pa.array(tool_created,   type=pa.timestamp("us", tz="UTC")),
            "tool_updated":              pa.array(tool_updated,   type=pa.timestamp("us", tz="UTC")),
            "tool_last_seen":            pa.array(tool_last_seen, type=pa.timestamp("us", tz="UTC")),
            "expired_date":              pa.array(expired_date,   type=pa.timestamp("us", tz="UTC")),
            "silk_metadata":             pa.array(silk_metadata,  type=schema.field("silk_metadata").type),
            "raw_object_references":     pa.array(raw_object_references, type=pa.list_(pa.utf8())),
            "source":                    pa.array(sources),
            "published_date":            pa.array(published_date, type=pa.timestamp("us", tz="UTC")),
            "tool_severity":             pa.array(tool_severities, type=pa.int64()),
            "remediation_type":          pa.array(remediation_types),
            "finding_category":          pa.array(finding_categories),
            "description":               pa.array(descriptions),
            "vulnerability_type_metadata": pa.array(
                vulnerability_type_metadata,
                type=schema.field("vulnerability_type_metadata").type,
            ),
            "risk_score":                pa.array(risk_scores, type=pa.int64()),
            "attack_vector":             pa.array(attack_vectors),
            "silk_id":                   pa.array(silk_ids),
            "silk_last_ingested":        pa.array(silk_last_ingested, type=pa.timestamp("us", tz="UTC")),
            "generated_silk_description": pa.array(generated_descs),
        },
        schema=schema,
    )


# ── CLI ────────────────────────────────────────────────────────────────────────

@click.command()
@click.option("--rows",        default=100_000,  show_default=True, help="Number of rows to generate")
@click.option("--row-groups",  default=0,        show_default=True, help="Row groups (0 = auto ~50K rows each)")
@click.option("--output",      default="./NormalizedRemediations.parquet", show_default=True)
@click.option("--null-pct",    default=0.05,     show_default=True, help="Fraction of nullable values set to null")
@click.option("--seed",        default=42,       show_default=True, help="Random seed")
@click.option("--compression", default="snappy",
              type=click.Choice(["none", "snappy", "gzip", "zstd"]), show_default=True)
def main(rows, row_groups, output, null_pct, seed, compression):
    """Generate synthetic NormalizedRemediations Parquet data for parquet2bson testing."""
    rng = np.random.default_rng(seed)
    random.seed(seed)
    Faker.seed(seed)

    rows_per_rg = 50_000
    if row_groups == 0:
        row_groups = max(1, math.ceil(rows / rows_per_rg))
    else:
        rows_per_rg = math.ceil(rows / row_groups)

    compression_map = {"none": "NONE", "snappy": "SNAPPY", "gzip": "GZIP", "zstd": "ZSTD"}

    click.echo(f"Generating {rows:,} rows | row_groups={row_groups} | compression={compression}")

    start = time.time()
    writer = None
    rows_written = 0

    for rg_idx in range(row_groups):
        n = min(rows_per_rg, rows - rows_written)
        if n <= 0:
            break

        batch = make_batch(n, rng, null_pct)
        table = pa.Table.from_batches([batch])

        if writer is None:
            writer = pq.ParquetWriter(output, table.schema,
                                      compression=compression_map[compression])

        writer.write_table(table, row_group_size=n)
        rows_written += n
        click.echo(f"  Row group {rg_idx + 1}/{row_groups}: {n:,} rows", err=True)

    if writer:
        writer.close()

    elapsed = time.time() - start
    file_size = os.path.getsize(output)

    click.echo(f"\n=== Generation Summary ===")
    click.echo(f"Output:       {output}")
    click.echo(f"Rows written: {rows_written:,}")
    click.echo(f"Row groups:   {row_groups}")
    click.echo(f"File size:    {file_size / 1_048_576:.1f} MB")
    click.echo(f"Elapsed:      {elapsed:.1f}s")


if __name__ == "__main__":
    main()
