#!/usr/bin/env bash
# GraphAr v2 POC: "ingest with DuckDB, read/update with Ladybug, inspect, compact".
# Usage: poc/demo.sh [dataset dir]    (default /tmp/graphar-v2-demo/social; it is wiped first)
set -euo pipefail
ROOT="$(cd "$(dirname "$0")/.." && pwd)"
DS="${1:-/tmp/graphar-v2-demo/social}"
LBUG="$ROOT/build/ladybug/tools/shell/lbug"
EXT="$ROOT/build/libgraphar.lbug_extension"
GV2="$ROOT/build/graphar-v2"
DUCKDB="$ROOT/build/poc/duckdb"
for f in "$LBUG" "$EXT" "$GV2" "$DUCKDB"; do
    [[ -x "$f" || -f "$f" ]] || { echo "missing $f, run poc/build.sh first"; exit 1; }
done
rm -rf "$DS"
mkdir -p "$(dirname "$DS")"

step() { printf '\n\033[1;34m==== %s\033[0m\n' "$*"; }
duck() {
    printf '\033[2m%s\033[0m\n' "$1"
    "$DUCKDB" -no-agent -c "$1"
}
lbug() {
    # $1: cypher statements (one per line); the attach prologue is added here.
    printf '\033[2m%s\033[0m\n' "$1"
    { echo "LOAD EXTENSION '$EXT';"; echo "ATTACH '$DS' AS g (DBTYPE graphar);"; echo "USE g;"; echo "$1"; } |
        "$LBUG" -m csv 2>&1 | sed 's/\x1b\[[0-9;]*[A-Za-z]//g' |
        grep -v -E '^(Opening the database|Enter ":help"|Extension: |Attached database|Used database|result$|\([0-9]+ (tuple|column)s?\)|Time: |Pipelines Finished|Current Pipeline|$)' || true
}

step "1. DuckDB: ingest a small social graph (each COPY = one v2 commit)"
duck "
CREATE TABLE person AS
    SELECT i AS id, 'person_' || i AS name, 18 + (hash(i) % 60)::INT AS age,
           (DATE '1960-01-01' + INTERVAL ((hash(i * 3) % 15000)) DAY)::DATE AS born
    FROM range(1000) t(i);
CREATE TABLE city AS
    SELECT * FROM (VALUES ('Amsterdam', 900000), ('Berlin', 3600000), ('Lisbon', 550000),
                          ('Paris', 2100000), ('Prague', 1300000)) v(name, population);
CREATE TABLE knows AS
    SELECT DISTINCT (hash(i) % 1000)::BIGINT AS src, (hash(i * 31 + 7) % 1000)::BIGINT AS dst,
           TIMESTAMP '2020-01-01' + INTERVAL ((hash(i * 5) % 1000000)) MINUTE AS since
    FROM range(6000) t(i) WHERE src <> dst;
CREATE TABLE lives_in AS
    SELECT p.id AS person_id, c.name AS city_name
    FROM person p JOIN (SELECT name, row_number() OVER (ORDER BY name) - 1 AS k FROM city) c ON p.id % 5 = c.k;

COPY person   TO '$DS' (FORMAT graphar_v2, VERTEX_TYPE 'Person', PRIMARY_KEY 'id', CHUNK_SIZE 256);
COPY city     TO '$DS' (FORMAT graphar_v2, VERTEX_TYPE 'City', PRIMARY_KEY 'name');
COPY knows    TO '$DS' (FORMAT graphar_v2, SRC 'Person', EDGE 'knows', DST 'Person', CHUNK_SIZE 1024);
COPY lives_in TO '$DS' (FORMAT graphar_v2, SRC 'Person', EDGE 'livesIn', DST 'City');
SELECT * FROM graphar_v2_snapshots('$DS');
"

step "2. Inspect: snapshot log, the latest snapshot file, data files"
"$GV2" log "$DS"
echo "--- $DS/_graphar/snapshots/$(ls "$DS/_graphar/snapshots" | tail -1)"
cat "$DS/_graphar/snapshots/$(ls "$DS/_graphar/snapshots" | tail -1)"
echo "--- data files (every name is unique; nothing is ever overwritten)"
(cd "$DS" && find vertex edge -type f | sort | head -20 && echo "... $(find vertex edge -type f | wc -l) files")

step "3. Ladybug: attach the same directory and query it with Cypher"
lbug "
CALL show_tables() RETURN name, type;
MATCH (p:Person) RETURN count(*) AS persons;
MATCH (:Person)-[k:knows]->(:Person) RETURN count(*) AS knows;
MATCH (p:Person)-[:livesIn]->(c:City) RETURN c.name, count(*) AS residents, avg(p.age) AS avg_age ORDER BY c.name;
MATCH (a:Person {id: 42})-[:knows]->(b:Person)-[:knows]->(c:Person) WHERE c.id <> 42 RETURN count(DISTINCT c) AS friends_of_friends;
"

step "4. Ladybug: SET / CREATE / DELETE (every auto-committed statement = one snapshot; an explicit transaction = one snapshot)"
lbug "
MATCH (p:Person) WHERE p.age >= 75 SET p.name = p.name + ' (senior)';
BEGIN TRANSACTION;
CREATE (:City {name: 'Utrecht', population: 360000});
CREATE (:Person {id: 5000, name: 'Ladybug User', age: 30, born: date('1996-06-06')});
MATCH (p:Person {id: 5000}), (c:City {name: 'Utrecht'}) CREATE (p)-[:livesIn]->(c);
MATCH (p:Person {id: 5000}), (f:Person) WHERE f.id < 3 CREATE (p)-[:knows {since: timestamp('2026-12-17 10:00:00')}]->(f);
COMMIT;
MATCH (p:Person) WHERE p.id >= 990 AND p.id < 1000 DETACH DELETE p;
MATCH (a:Person {id: 42})-[k:knows]->(b:Person) DELETE k;
MATCH (p:Person {id: 5000})-[:knows]->(f:Person) RETURN p.name, f.id, f.name;
"

step "5. DuckDB: sees Ladybug's commits; time travel to the ingest snapshot"
duck "
SELECT snapshot, operation, writer, changed_types, summary FROM graphar_v2_snapshots('$DS');
SELECT id, name, age FROM graphar_v2_vertices('$DS', 'Person') WHERE name LIKE '%senior%' ORDER BY id LIMIT 3;
SELECT * FROM graphar_v2_edges('$DS', 'Person', 'livesIn', 'City') WHERE src_id = 5000;
SELECT 'latest' AS at, count(*) AS persons FROM graphar_v2_vertices('$DS', 'Person')
UNION ALL
SELECT 'snapshot 4', count(*) FROM graphar_v2_vertices('$DS', 'Person', snapshot := 4);
-- what changed between the ingest (snapshot 4) and now?
SELECT coalesce(n.id, o.id) AS id, o.name AS before, n.name AS after
FROM graphar_v2_vertices('$DS', 'Person', snapshot := 4) o
FULL JOIN graphar_v2_vertices('$DS', 'Person') n USING (_graphArVertexIndex)
WHERE o.name IS DISTINCT FROM n.name ORDER BY id LIMIT 8;
"

step "6. Inspect: copy-on-write chunk, deletion vectors, edge delta levels"
"$GV2" show "$DS" | head -40
echo "--- manifests are plain Parquet (one per changed type per commit):"
duck "
SELECT kind, adj_list, \"group\", chunk, level, row_count, path
FROM read_parquet('$DS/_graphar/manifests/*.parquet')
WHERE kind LIKE '%dv%' OR level > 0 LIMIT 12;
SELECT * FROM read_parquet('$DS/vertex/Person/_dv/*') LIMIT 5;
"

step "7. Compact (Ladybug CHECKPOINT; graphar_v2_compact in DuckDB or 'graphar-v2 compact' do the same)"
lbug "CHECKPOINT;"
"$GV2" log "$DS" | tail -6
duck "SELECT count(*) AS knows_after_compaction FROM graphar_v2_edges('$DS', 'Person', 'knows', 'Person');"
lbug "MATCH (:Person)-[k:knows]->(:Person) RETURN count(*) AS knows_after_compaction;"

step "Done. Dataset: $DS"
echo "Try: $GV2 log $DS | $GV2 show $DS [snapshot] | $GV2 files $DS | $GV2 cat $DS Person [snapshot] [limit]"
