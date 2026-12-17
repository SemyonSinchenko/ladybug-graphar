#!/usr/bin/env bash
# Builds the GraphAr v2 POC:
#   build/ladybug/tools/shell/lbug          Ladybug shell
#   build/libgraphar.lbug_extension         Ladybug extension (read-only v1 + writable v2 attach)
#   build/graphar-v2                        CLI: log / show / files / cat / compact / init
#   build/poc/duckdb                        DuckDB 2.0.1 shell with duckdb-graphar (+ v2 functions) linked in
#
# Env: JOBS (default nproc), DUCKDB_SRC (an existing DuckDB checkout at the pinned commit).
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
JOBS="${JOBS:-$(nproc)}"
POC="$ROOT/build/poc"
mkdir -p "$POC"
LAUNCHER=()
if command -v ccache >/dev/null; then
    LAUNCHER=(-DCMAKE_C_COMPILER_LAUNCHER=ccache -DCMAKE_CXX_COMPILER_LAUNCHER=ccache)
fi

echo "== 1/3 Ladybug + extension + graphar-v2 CLI"
cmake -S "$ROOT" -B "$ROOT/build" -G Ninja -DCMAKE_BUILD_TYPE=Release "${LAUNCHER[@]}"
cmake --build "$ROOT/build" -j "$JOBS"

echo "== 2/3 libgraphar (with v2) installed into build/poc/graphar-install"
cmake -S "$ROOT/incubator-graphar/cpp" -B "$POC/graphar-build" -G Ninja -DCMAKE_BUILD_TYPE=Release \
    -DCMAKE_INSTALL_PREFIX="$POC/graphar-install" -DBUILD_TESTS=OFF -DBUILD_EXAMPLES=OFF \
    -DGRAPHAR_INSTALL=ON "${LAUNCHER[@]}"
cmake --build "$POC/graphar-build" -j "$JOBS" --target install

echo "== 3/3 DuckDB shell with duckdb-graphar"
DUCKDB_COMMIT="$( (git -C "$ROOT/duckdb-graphar" ls-tree HEAD duckdb 2>/dev/null || true) | awk '{print $3}')"
DUCKDB_COMMIT="${DUCKDB_COMMIT:-8d78114e90a53823803660bf821f6073ac87da8c}"
if [[ -z "${DUCKDB_SRC:-}" ]]; then
    if [[ -f "$ROOT/duckdb-graphar/duckdb/CMakeLists.txt" ]]; then
        DUCKDB_SRC="$ROOT/duckdb-graphar/duckdb"       # git clone --recursive
    else
        DUCKDB_SRC="$POC/duckdb-src"
        if [[ ! -f "$DUCKDB_SRC/CMakeLists.txt" ]]; then
            echo "   downloading DuckDB source at $DUCKDB_COMMIT"
            curl -fsSL "https://github.com/duckdb/duckdb/archive/$DUCKDB_COMMIT.tar.gz" -o "$POC/duckdb.tar.gz"
            mkdir -p "$DUCKDB_SRC"
            tar -xzf "$POC/duckdb.tar.gz" -C "$DUCKDB_SRC" --strip-components=1
        fi
    fi
fi
cmake -S "$DUCKDB_SRC" -B "$POC/duckdb-build" -G Ninja -DCMAKE_BUILD_TYPE=Release "${LAUNCHER[@]}" \
    -DOVERRIDE_GIT_DESCRIBE=v2.0.1 -DBUILD_UNITTESTS=0 \
    -DDUCKDB_EXTENSION_CONFIGS="$ROOT/duckdb-graphar/extension_config.cmake" \
    -DGRAPHAR_ROOT="$POC/graphar-install" -DGRAPHAR_SRC_DIR="$ROOT/incubator-graphar"
cmake --build "$POC/duckdb-build" -j "$JOBS" --target duckdb
ln -sf "$POC/duckdb-build/duckdb" "$POC/duckdb"

echo
echo "Built:"
echo "  $ROOT/build/ladybug/tools/shell/lbug"
echo "  $ROOT/build/libgraphar.lbug_extension"
echo "  $ROOT/build/graphar-v2"
echo "  $POC/duckdb"
echo "Next: poc/demo.sh"
