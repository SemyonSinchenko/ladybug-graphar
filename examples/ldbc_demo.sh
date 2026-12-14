#!/usr/bin/env bash
# LDBC SNB SF0.1 demo of the GraphAr extension, driven through the Ladybug shell:
#
#   1. LDBC CSV -> Ladybug (built-in CSV reader) -> GraphAr (CALL graphar_export)
#   2. CALL graphar_attach on the GraphAr output in a fresh in-memory database, then the LDBC
#      Interactive Short/Complex queries of examples/ldbc_queries.cypher run on the GraphAr
#      files in place.
#
# Usage: examples/ldbc_demo.sh [ldbc-sf01-dir] [output-dir]
# Environment: LBUG (shell binary), EXT (extension) default to the ones in ./build.
#
# Scripts are piped with `-m csv`: in the default box mode the shell queries the terminal
# cursor position and reads the answer from stdin, which corrupts piped input.
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
LBUG="${LBUG:-$ROOT/build/ladybug/tools/shell/lbug}"
EXT="${EXT:-$ROOT/build/libgraphar.lbug_extension}"
DATA="$(cd "${1:-$ROOT/data/ldbc-sf01}" && pwd)"
OUT="${2:-/tmp/ldbc-graphar}"

echo "== 1. LDBC CSV ($DATA) -> Ladybug -> GraphAr ($OUT)"
rm -rf "$OUT"
(
    cd "$DATA" # copy.cypher uses paths relative to the dataset directory
    {
        echo "LOAD EXTENSION '$EXT';"
        cat schema.cypher copy.cypher
        echo "CALL graphar_export('$OUT', 'ldbc');"
    } | "$LBUG" -m csv -b -s | sed -n '/^kind,graphar_type/,$p'
)

echo
echo "== 2. LDBC queries over the GraphAr files ($OUT/ldbc.graph.yml)"
{
    echo "LOAD EXTENSION '$EXT';"
    echo "CALL graphar_attach('$OUT/ldbc.graph.yml');"
    cat "$ROOT/examples/ldbc_queries.cypher"
} | "$LBUG" -m csv -b
