#!/usr/bin/env bash
# =============================================================================
# ingest.sh — Load parquet2bson output into MongoDB via mongorestore
#
# Usage:
#   MONGO_URI=mongodb://host:27017 BSON_DIR=./bson_output ./ingest.sh
#
# Override any variable via environment:
#   MONGO_URI                 — MongoDB connection string (default: localhost:27017)
#   BSON_DIR                  — Directory of BSON files produced by parquet2bson
#   NUM_WORKERS               — Insertion workers per collection (default: 8)
#   BATCH_SIZE                — Docs per insert batch (default: 1000)
#   NUM_PARALLEL_COLLECTIONS  — Collections to restore in parallel (default: 4)
# =============================================================================
set -euo pipefail

# ── Configuration ─────────────────────────────────────────────────────────────
MONGO_URI="${MONGO_URI:-mongodb://localhost:27017}"
BSON_DIR="${BSON_DIR:-./bson_output}"
NUM_WORKERS="${NUM_WORKERS:-8}"
BATCH_SIZE="${BATCH_SIZE:-1000}"
NUM_PARALLEL_COLLECTIONS="${NUM_PARALLEL_COLLECTIONS:-4}"

# ── Pre-flight checks ─────────────────────────────────────────────────────────
if ! command -v mongorestore &>/dev/null; then
  echo "ERROR: mongorestore not found in PATH."
  echo "Install MongoDB Database Tools: https://www.mongodb.com/docs/database-tools/"
  exit 1
fi

if [ ! -d "$BSON_DIR" ]; then
  echo "ERROR: BSON directory not found: $BSON_DIR"
  exit 1
fi

MONGORESTORE_VERSION=$(mongorestore --version 2>&1 | head -1)
echo "mongorestore: $MONGORESTORE_VERSION"
echo "BSON dir:     $BSON_DIR"
echo "Target URI:   $MONGO_URI"
echo ""

# ── Safety warning ────────────────────────────────────────────────────────────
echo "WARNING: --drop is enabled. Existing data in target collections WILL BE DELETED."
echo "Press Ctrl-C within 5 seconds to abort..."
sleep 5
echo "Proceeding..."
echo ""

# ── Timing start ─────────────────────────────────────────────────────────────
START_TIME=$(date +%s)
echo "Ingestion started at: $(date)"

# ── mongorestore ──────────────────────────────────────────────────────────────
#
# Flag explanations:
#   --numInsertionWorkersPerCollection  Multiple goroutines per collection.
#                                       Increase for fast networks/SSDs.
#   --batchSize                         Docs per insert batch. 1000 is a good
#                                       default; raise to 5000 for LAN/NVMe.
#   --bypassDocumentValidation          Skip server-side JSON schema validation.
#                                       Remove if you have schema rules to enforce.
#   --noIndexRestore                    Skip index recreation during restore.
#                                       Build indexes afterward for faster load.
#   --drop                              DROP target collection before inserting.
#                                       DESTRUCTIVE — remove to append instead.
#   --numParallelCollections            Collections restored simultaneously.
#   --writeConcern                      w:1 = driver-ack, j:false = no journal flush.
#                                       Fastest safe option. Use {w:"majority"}
#                                       for replica-set durability.

mongorestore \
  --uri="$MONGO_URI" \
  --dir="$BSON_DIR" \
  --numInsertionWorkersPerCollection="$NUM_WORKERS" \
  --batchSize="$BATCH_SIZE" \
  --bypassDocumentValidation \
  --noIndexRestore \
  --drop \
  --numParallelCollections="$NUM_PARALLEL_COLLECTIONS" \
  --writeConcern='{w: 1, j: false}'

# ── Timing end ────────────────────────────────────────────────────────────────
END_TIME=$(date +%s)
ELAPSED=$((END_TIME - START_TIME))
echo ""
echo "Ingestion completed at: $(date)"
echo "Total ingestion time:   ${ELAPSED}s"
