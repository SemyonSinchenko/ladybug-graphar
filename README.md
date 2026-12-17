# Apache GraphAr extension for Ladybug (MVP)

A [Ladybug](https://github.com/LadybugDB/ladybug) extension that makes
[Apache GraphAr](https://graphar.apache.org/) a native, read-only storage format
of the database:

- **Query GraphAr in place.** `CALL graphar_attach('<graph.yml>')` exposes every
  GraphAr vertex type as a node table and every edge type as a rel table. Cypher
  queries scan the GraphAr parquet chunks directly and traverse the GraphAr CSR
  (`ordered_by_source`) and CSC (`ordered_by_dest`) adjacency lists. Nothing is
  imported or copied.
- **Write GraphAr.** `CALL graphar_export('<dir>', '<name>')` writes all node
  and rel tables of a Ladybug database as a GraphAr graph: parquet chunks, CSR
  plus CSC adjacency lists with offsets, and the YAML metadata. Combined with
  Ladybug's built-in CSV reader, this converts e.g. the LDBC SNB CSV files to
  GraphAr.

It is built on GraphAr's C++ library (`incubator-graphar` submodule) and plugs
into Ladybug's extension storage hooks, the same mechanism the official `lance`
extension uses. This is a proof of concept: local filesystem, parquet, and
ordered (CSR/CSC) adjacency lists only.

## GraphAr v2 POC (transactional, read-write)

[poc/README.md](poc/README.md): one GraphAr v2 dataset (snapshots, deletion vectors,
copy-on-write) written by DuckDB and read/updated by Ladybug through
`ATTACH '<dir>' AS g (DBTYPE graphar)`. Build with `poc/build.sh`, run `poc/demo.sh`,
or use `poc/Dockerfile`. A static site that explains v1 vs v2, the spec and the POC lives in
`site/` (`pip install markdown && python site/build.py`, published by `.github/workflows/pages.yml`).

## Usage

```cypher
LOAD EXTENSION '/path/to/libgraphar.lbug_extension';

-- Query a GraphAr graph in place (the YAML may be anywhere; data files are
-- resolved relative to it, or to its `prefix`).
CALL graphar_attach('/data/ldbc/ldbc.graph.yml');
MATCH (p:Person {id: 933})-[:knows]-(f:Person) RETURN f.firstName, f.lastName;

-- Export the whole database as a GraphAr graph.
CALL graphar_export('/data/out', 'ldbc');
CALL graphar_export('/data/out', 'ldbc', vertex_chunk_size := 4096, edge_chunk_size := 16384);
```

`graphar_attach` generates one DDL statement per type. Tables can also be
declared by hand, e.g. to expose a subset of the properties:

```cypher
CREATE NODE TABLE person(id INT64, firstName STRING, PRIMARY KEY(id))
    WITH (format = 'graphar', storage = '/data/ldbc_sample/parquet/ldbc_sample.graph.yml');
CREATE REL TABLE knows(FROM person TO person, creationDate STRING)
    WITH (format = 'graphar', storage = '/data/ldbc_sample/parquet/ldbc_sample.graph.yml',
          storage_direction = 'both');
```

`graphar_export` expands into one `COPY ... TO '<dir>/<type>.vertex.gar'` /
`'<dir>/<src>_<edge>_<dst>.edge.gar'` per table, followed by
`graphar_export_finalize`, which writes `<dir>/<name>.graph.yml`. The `.gar`
paths only carry the type name; no such file is created. The `COPY` form can
be used directly to export a single type (see `src/graphar_export.cpp`).

### Mapping

| GraphAr | Ladybug |
|---|---|
| vertex type | node table of the same name; primary key = the `is_primary` property |
| edge type `(src)-[edge]->(dst)` | rel table `edge` `FROM src TO dst` |
| vertex index (row position) | node offset (no id mapping) |
| `ordered_by_source` adjacency list (required) | forward extends |
| `ordered_by_dest` adjacency list | backward and undirected extends; without it the table is created with `storage_direction = 'fwd'` |
| edge position in `ordered_by_source` | rel `_ID` (backward scans map their rows to it, so `id(e)` is the same in both directions) |
| vertex chunk | scan morsel (parallel node scans) |
| `bool, int32, int64, float, double, string, date, timestamp` | `BOOL, INT32, INT64, FLOAT, DOUBLE, STRING, DATE, TIMESTAMP_MS` (`list<...>` is read as `LIST`) |

Node scans read only the property groups a query needs, and skip vertex
chunks that a semi-join mask rules out. Rel scans load the per-direction CSR
offsets once per table (one `int64` per vertex). They then read only the
adjacency and property chunks of the bound vertices, one GraphAr edge chunk at
a time per scanning thread.

The export writes one parquet property group per type and both adjacency
lists, sorted by (source, destination) and (destination, source).

## Building

Requirements:
- a C++20 compiler, CMake, Ninja, Python 3, OpenSSL (the Ladybug requirements);
- Apache Arrow C++ with Parquet, Dataset and Acero (≥ 21).

On Ubuntu 26.04:

```bash
sudo apt-get install -y ninja-build libssl-dev \
    libarrow-dev libparquet-dev libarrow-dataset-dev libarrow-acero-dev
```

On older Ubuntu/Debian, use the Apache Arrow APT repository
(<https://arrow.apache.org/install/>).

```bash
git submodule update --init ladybug incubator-graphar
make            # configure + build into ./build
```

This produces:

- `build/libgraphar.lbug_extension`: the extension
- `build/ladybug/tools/shell/lbug`: the Ladybug shell, built from the same
  `ladybug` submodule commit. An extension only loads into the Ladybug build it
  was compiled against.
- `build/graphar_extension_test`: the test harness

## Demo: LDBC SNB SF0.1

```bash
scripts/download-test-data.sh     # data/ldbc-sf01 (~65 MB CSV) + data/graphar-testing
examples/ldbc_demo.sh             # both steps below, through the lbug shell
```

Or step by step in the shell (run it from the dataset directory, because
Ladybug's `copy.cypher` uses relative paths):

```bash
cd data/ldbc-sf01
../../build/ladybug/tools/shell/lbug
```

```cypher
-- 1. LDBC CSV -> Ladybug (built-in CSV reader) -> GraphAr
LOAD EXTENSION '/abs/path/to/build/libgraphar.lbug_extension';
-- paste schema.cypher and copy.cypher here, then:
CALL graphar_export('/tmp/ldbc-graphar', 'ldbc');
```

```cypher
-- 2. In a new shell (fresh in-memory database): query the GraphAr files in place
LOAD EXTENSION '/abs/path/to/build/libgraphar.lbug_extension';
CALL graphar_attach('/tmp/ldbc-graphar/ldbc.graph.yml');
-- the LDBC Interactive Short/Complex queries: examples/ldbc_queries.cypher
MATCH (n:Person {id: 933})-[:Person_isLocatedIn]->(p:Place) RETURN n.firstName, p.name;
```

To pipe a script into the shell, use `-m csv` (or `-m line`), e.g.
`cat script.cypher | lbug -m csv`. In the default box output mode, the shell
asks the terminal for the cursor position and reads the answer from stdin.
With piped input it consumes script bytes instead, which corrupts later
statements.

`examples/ldbc_queries.cypher` contains IS1–IS7 and IC2, 3, 4, 6, 8, 11, 12 and
13 from Ladybug's test suite. Their expected results are in
`ladybug/test/test_files/ldbc/ldbc_interactive/*.test`.

## Tests

`make test` (CTest) runs `build/graphar_extension_test`:

1. **Smoke.** A small native graph is exported with 2-row chunks, attached in
   a fresh database, and 25 queries must return identical results on both.
   The queries cover forward, backward and undirected extends, edge
   properties, NULLs, parallel edges and self loops, var-length and shortest
   paths, multi-label scans and rel-ID consistency.
2. **LDBC** (with `data/ldbc-sf01`). Load SF0.1 from CSV, export, check every
   exported count against the native table, attach, then run Ladybug's LDBC
   IS/IC test queries against the GraphAr graph and compare with the expected
   results.
3. **Interop** (with `data/graphar-testing`). Attach GraphAr's own
   `ldbc_sample` test graph, written by another GraphAr implementation (split
   property groups, unordered plus ordered adjacency lists), and check counts
   and that the CSR and CSC traversals agree.

## Limitations

- **Read-only.** GraphAr-backed tables reject writes. Labels and unordered
  (COO) adjacency lists are ignored.
- **No index.** Primary-key lookups (`{id: ...}`) are a full scan plus filter.
  Column predicates are not pushed into the parquet reader.
- **Tested only for the local filesystem and parquet chunks.** Object-store
  URIs and CSV/ORC chunks are passed to GraphAr as is.
- **Export:**
  - It collects each table in memory before writing.
  - Node offsets must be dense: a table with deleted nodes is refused.
  - `LIST` and other nested types are not exported yet.
- **On-disk databases cannot be reopened.** A database file that contains
  GraphAr tables cannot be reopened by a shell that loads the extension
  dynamically. Ladybug recreates external tables during recovery, before
  `LOAD EXTENSION` can run. Lance has the same limitation. Attaching is
  instant (the metadata is read lazily), so use an in-memory database and
  `graphar_attach` per session.
- **Rel IDs for backward scans.** When a backward scan asks for rel IDs, both
  adjacency lists of that edge type are loaded and sorted once to map
  `ordered_by_dest` rows to `ordered_by_source` positions.

## GraphAr C++

Bugs found in GraphAr C++ while building this extension are listed in
[GRAPHAR_PATCHES.md](GRAPHAR_PATCHES.md), together with the ones already fixed
upstream. The submodule is used unmodified and embedded with
`add_subdirectory()`.

## Layout

| Path | Contents |
|---|---|
| `src/graphar_extension.cpp` | entry points, registration of the storage hooks and functions |
| `src/graphar_node_table.cpp`, `src/graphar_rel_table.cpp` | GraphAr-backed node/rel tables (`ColumnarNodeTableBase` / `ColumnarRelTableBase`) |
| `src/graphar_attach.cpp` | `graphar_attach` |
| `src/graphar_export.cpp` | `graphar_export`, `graphar_export_finalize`, `COPY ... TO '*.gar'` |
| `src/graphar_utils.cpp` | graph loading, type mapping, Arrow → Ladybug vectors |
| `test/graphar_test.cpp` | tests |
| `examples/` | LDBC demo script and queries |

## License

MIT, see [LICENSE](LICENSE). Apache GraphAr is licensed under the Apache
License 2.0.
