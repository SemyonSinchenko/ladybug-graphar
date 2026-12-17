# GraphAr v2 POC: one transactional graph, two engines

A proof of concept of "Apache Iceberg for graphs": a GraphAr dataset with snapshots, atomic
commits, deletion vectors and copy-on-write chunks. Two engines read and write the same directory:

- **DuckDB** ingests (`COPY ... TO '<dir>' (FORMAT graphar_v2, ...)`) and reads (`graphar_v2_*` table functions).
- **Ladybug** attaches the directory as a writable graph database (`ATTACH '<dir>' AS g (DBTYPE graphar)`) and runs
  Cypher `MATCH` / `CREATE` / `SET` / `DELETE` / `MERGE` / `CHECKPOINT` on it.
- **`graphar-v2`** (CLI) prints the snapshot log, the files of a snapshot and the rows of a type, and runs compaction.

Only the happy path is covered. See [Shortcuts and known gaps](#shortcuts-and-known-gaps).

## Quick start

```bash
git clone --recursive -b graphar-extension https://github.com/SemyonSinchenko/ladybug-graphar.git
cd ladybug-graphar

# a) Docker (Ubuntu 26.04 base, ~10-20 min build)
docker build -f poc/Dockerfile -t graphar-v2-poc .
docker run --rm -it graphar-v2-poc        # runs the demo on /data/social, then opens a shell

# b) natively on Ubuntu 26.04 (see poc/Dockerfile for the apt packages)
poc/build.sh                               # ccache is used when installed
poc/demo.sh                                # dataset in /tmp/graphar-v2-demo/social
```

`poc/build.sh` produces:

| Artifact | What |
|---|---|
| `build/ladybug/tools/shell/lbug` | Ladybug shell (an extension only loads into the Ladybug build it was compiled with) |
| `build/libgraphar.lbug_extension` | Ladybug extension: the v1 read-only `graphar_attach` plus the v2 writable `ATTACH ... (DBTYPE graphar)` |
| `build/graphar-v2` | CLI: `init`, `log`, `show`, `files`, `cat`, `compact` |
| `build/poc/duckdb` | DuckDB 2.0.1 shell with duckdb-graphar statically linked (plus the v2 functions) |

The DuckDB source comes from the `duckdb-graphar/duckdb` submodule when it is checked out. Otherwise
`build.sh` downloads the pinned commit (8d78114) from GitHub into `build/poc/duckdb-src`.

## What the demo does

`poc/demo.sh` prints every statement before running it.

1. **DuckDB ingest.** 1000 `Person`, 5 `City`, ~6000 `knows`, 1000 `livesIn`. Four `COPY` statements make four
   commits (snapshots 1-4). Types are created from the query columns. Edges are given by the primary keys of
   their endpoints.
2. **Inspect.** The snapshot log, one snapshot YAML, and the data files. Every file name carries a random
   suffix, so nothing is overwritten in place.
3. **Ladybug reads.** Counts, a per-city aggregate, friends of friends.
4. **Ladybug writes:**
   - `SET` on 60 persons is a copy-on-write rewrite of the touched vertex chunks.
   - An explicit transaction creates a city, a person and edges in one snapshot.
   - `DETACH DELETE` writes a vertex deletion vector plus edge deletion vectors.
   - `DELETE` of edges writes edge deletion vectors.
5. **DuckDB sees all of it**, including time travel: `snapshot := 4`, and a diff of "before" vs "now" as a plain
   SQL join of two snapshots.
6. **Inspect again.** `graphar-v2 show` lists chunks, deletion vectors and edge "levels" (deltas). The manifests
   are plain Parquet, so DuckDB's `read_parquet` can query them, and the deletion-vector files too.
7. **Compact.** Ladybug `CHECKPOINT` merges each edge partition's levels and DVs into one level and commits a new
   snapshot. Both engines then report the same edge count.

## Reference

### DuckDB

```sql
-- ingest: one COPY = one commit; the type is created on first use
COPY (SELECT id, name, age FROM people) TO '/data/g'
    (FORMAT graphar_v2, VERTEX_TYPE 'Person', PRIMARY_KEY 'id', CHUNK_SIZE 1024);
COPY (SELECT src_id, dst_id, since FROM friends) TO '/data/g'   -- first two columns: endpoint primary keys
    (FORMAT graphar_v2, SRC 'Person', EDGE 'knows', DST 'Person');

SELECT * FROM graphar_v2_vertices('/data/g', 'Person');                     -- latest snapshot
SELECT * FROM graphar_v2_vertices('/data/g', 'Person', snapshot := 3);      -- time travel
SELECT * FROM graphar_v2_edges('/data/g', 'Person', 'knows', 'Person');     -- src_<pk>, dst_<pk>, ids, properties
SELECT * FROM graphar_v2_snapshots('/data/g');
SELECT * FROM graphar_v2_compact('/data/g');
SELECT * FROM read_parquet('/data/g/_graphar/manifests/*.parquet');         -- raw manifests
```

### Ladybug

```cypher
LOAD EXTENSION '/path/to/build/libgraphar.lbug_extension';
ATTACH '/data/g' AS g (DBTYPE graphar);    -- an empty or missing directory creates a new dataset
USE g;
CREATE NODE TABLE City(name STRING PRIMARY KEY, population INT64);
CREATE REL TABLE livesIn(FROM Person TO City);
MATCH (p:Person {id: 1}) SET p.name = 'x';
CHECKPOINT;                                 -- compaction
```

Each auto-committed statement makes one snapshot, and so does each `BEGIN TRANSACTION ... COMMIT`.
Every transaction pins the latest snapshot when it starts, so commits made in the meantime by DuckDB (or
another Ladybug process) show up in the next transaction.

### CLI

```bash
graphar-v2 log   <dir>                    # snapshot history with per-commit summaries
graphar-v2 show  <dir> [snapshot]         # types, chunks, DVs, edge levels of a snapshot
graphar-v2 files <dir> [snapshot]         # every file the snapshot references
graphar-v2 cat   <dir> <type> [snapshot] [limit]
graphar-v2 compact <dir>
graphar-v2 init  <graph.yml>              # adopt an existing v1 GraphAr graph as snapshot 0 (files are referenced, not copied)
```

## On disk

```
<dir>/
  <name>.graph.yml                         v1 entry point (see gaps: currently the empty snapshot-0 view)
  _graphar/
    HEAD                                   hint only; readers list snapshots/ to find the latest
    snapshots/00000000000000000007.yml     one immutable file per commit, created with link() (fails if it exists)
    manifests/<uid>.parquet                one per changed type per commit: kind, adj_list, group, chunk, level, path, ...
    schema/<uid>/*.yml                     schema copy, written when a commit changes the schema
  vertex/<Type>/<group>/chunk<k>.<uid>     Parquet; copy-on-write on update
  vertex/<Type>/_dv/chunk<k>.<uid>         deletion vector (Parquet, int64 column "row")
  edge/<Src_edge_Dst>/<adj_list>/adj_list/part<p>/L<uid>/chunk<j>.<uid>    one level per commit per partition
  edge/<Src_edge_Dst>/<adj_list>/<group>/part<p>/L<uid>/chunk<j>.<uid>
  edge/<Src_edge_Dst>/<adj_list>/offset/chunk<p>.<uid>
  edge/<Src_edge_Dst>/<adj_list>/_dv/part<p>-L<seq>.<uid>
```

The format is described in `incubator-graphar/docs/specification/v2-transactions.md` (draft).

## Optimistic concurrency

Writers never lock. A commit writes all its data files and manifests, then tries to create snapshot `n+1`
with `link()`. If another writer won, the commit checks the snapshots it missed:
- **Rebase:** they changed only other types, so the commit retries as `n+2`.
- **Conflict:** they touched the same type or the schema, so the commit fails with a conflict error.

`build/graphar_v2_smoke` runs a scripted conflict. There is no interactive demo of it.

## Shortcuts and known gaps

Happy path only. Deliberately not done:

- **Ladybug storage is built on the in-memory mock from Ladybug's own writable-storage test**
  (`ladybug/test/storage/writable_storage_extension_test.cpp`, adapted in `src/graphar_v2_storage.cpp`).
  - Attaching or pinning a snapshot loads the whole graph into memory.
  - A commit diffs the working copy against the base snapshot.
  - There is no filter pushdown and no primary-key index.
  - Fine for demo sizes, not for real data.
- **Ladybug var-length / shortest-path queries fail** on a v2 database ("Cannot find table catalog entry"):
  recursive joins and GDS hard-code Ladybug's own on-disk graph. Plain, backward and undirected extends work.
- **Ladybug `DROP TABLE` / `ALTER TABLE` are rejected**: the v2 library has no drop or alter commit yet.
- **Ladybug symbol visibility:** the extension uses Ladybug internals that are not `LBUG_API`. So the top-level
  CMake builds Ladybug with default symbol visibility (`lbug_graphar_export_all`), and one non-exported
  function (`StorageTransaction::get`) is inlined. This needs a proper fix in Ladybug.
- **DuckDB reads go through libgraphar's merge-on-read** and are materialized in memory: no DuckDB Parquet
  reader, no projection or filter pushdown.
- **DuckDB writes are append-only.** `COPY` buffers all rows in memory and commits once.
  - Edges reference endpoints by primary key, so the endpoints must already exist.
  - There is no SQL `UPDATE` / `DELETE` of graph data from DuckDB.
- **The v1 view is not maintained.** The spec says `<name>.graph.yml` should be the v1 view of the latest
  compacted snapshot. Here it stays the empty snapshot-0 graph, so v1 readers see nothing new. `graphar-v2 init`
  (v1 → v2 adoption) does work.
- **No expiry or garbage collection** of unreferenced files. Old snapshots stay readable forever.
- **Compaction covers edges only.** Vertex deletion vectors stay, because vertex ids are stable by design.
- **Local filesystem only.** The commit relies on `link()`; object stores need the catalog or conditional-put
  variant of the commit interface described in the spec.
- **Errors:** most corner cases end in an exception with a short message rather than a clean error path.
- **Type mapping:**
  - DuckDB `TINYINT/SMALLINT/INTEGER` → `int32`, other integers → `int64`, `DECIMAL` → `double`.
  - `TIMESTAMP*` → `timestamp(ms)`.
  - Anything else is stored as a string.

## Code map

| Path | What |
|---|---|
| `incubator-graphar/docs/specification/v2-transactions.md` | the v2 spec draft |
| `incubator-graphar/cpp/src/graphar/v2/v2.{h,cc}` | libgraphar v2: dataset, snapshots, transactions, merge-on-read, compaction |
| `incubator-graphar/cpp/tools/graphar_v2{,_smoke}.cc` | CLI and smoke test |
| `src/graphar_v2_storage.cpp` | Ladybug storage extension (`DBTYPE graphar`) |
| `duckdb-graphar/src/v2/graphar_v2.cpp` | DuckDB `COPY ... (FORMAT graphar_v2)` and `graphar_v2_*` functions |
| `poc/` | build script, demo, Dockerfile, this file |
