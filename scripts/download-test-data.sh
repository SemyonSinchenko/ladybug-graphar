#!/usr/bin/env bash
# Downloads the datasets used by the tests and the demo into ./data (git-ignored):
#
#   data/ldbc-sf01       LDBC SNB SF0.1 as CSV, in the layout of Ladybug's dataset repository
#                        (https://github.com/ladybugdb/dataset, directory ldbc-sf01), including
#                        schema.cypher and copy.cypher.
#   data/graphar-testing ldbc_sample/parquet of apache/incubator-graphar-testing, a GraphAr graph
#                        written by another GraphAr implementation (interop check).
#
# Usage: scripts/download-test-data.sh [data-dir]
set -euo pipefail

DATA_DIR="${1:-$(cd "$(dirname "$0")/.." && pwd)/data}"
mkdir -p "$DATA_DIR"

LDBC_DIR="$DATA_DIR/ldbc-sf01"
if [ ! -f "$LDBC_DIR/copy.cypher" ]; then
    echo "Downloading LDBC SNB SF0.1 (CSV, ~65 MB) into $LDBC_DIR"
    mkdir -p "$LDBC_DIR"
    curl -fsSL "https://api.github.com/repos/ladybugdb/dataset/contents/ldbc-sf01" |
        grep '"download_url"' | cut -d'"' -f4 |
        (cd "$LDBC_DIR" && xargs -n 1 -P 8 curl -fsSLO)
else
    echo "LDBC SNB SF0.1 already present in $LDBC_DIR"
fi

TESTING_DIR="$DATA_DIR/graphar-testing"
if [ ! -d "$TESTING_DIR/ldbc_sample/parquet" ]; then
    echo "Fetching ldbc_sample from apache/incubator-graphar-testing into $TESTING_DIR"
    rm -rf "$TESTING_DIR"
    git clone -q --depth 1 --filter=blob:none --sparse \
        https://github.com/apache/incubator-graphar-testing.git "$TESTING_DIR"
    git -C "$TESTING_DIR" sparse-checkout set ldbc_sample/parquet
else
    echo "graphar-testing ldbc_sample already present in $TESTING_DIR"
fi
