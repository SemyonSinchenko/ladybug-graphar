// End-to-end tests of the GraphAr extension.
//
// Usage:
//   graphar_extension_test --extension <libgraphar.lbug_extension> --work-dir <dir>
//       [--ldbc-data <ldbc-sf01 csv dir>] [--ldbc-queries <dir with interactive_*.test>]
//
// 1. Smoke test: builds a small native graph, exports it with graphar_export (tiny chunk sizes,
//    so every scan crosses GraphAr chunk boundaries), attaches the result in a fresh database
//    with graphar_attach, and checks that a set of queries (FWD/BWD/undirected extends, edge
//    properties, NULLs, var-length and shortest paths, multi-label scans, rel ID consistency)
//    return the same results on the native and on the GraphAr-backed graph.
// 2. LDBC (when --ldbc-data exists): loads LDBC SNB SF0.1 from CSV (Ladybug dataset layout:
//    schema.cypher + copy.cypher), exports it to GraphAr, attaches it in a fresh database and
//    runs the LDBC Interactive Short/Complex queries of Ladybug's test suite against the
//    GraphAr-backed graph, comparing with the expected results of the .test files.
// 3. Interop (when --graphar-testing exists): attaches the `ldbc_sample` graph of
//    apache/incubator-graphar-testing, written by another GraphAr implementation (split
//    property groups, unordered + ordered adjacency lists), and checks counts and that FWD
//    and BWD traversals agree.
//
// Exits non-zero on the first failure.

#include <algorithm>
#include <chrono>
#include <filesystem>
#include <fstream>
#include <iostream>
#include <map>
#include <memory>
#include <regex>
#include <sstream>
#include <string>
#include <vector>

#include "main/connection.h"
#include "main/database.h"
#include "processor/result/flat_tuple.h"

namespace fs = std::filesystem;
using lbug::main::Connection;
using lbug::main::Database;
using lbug::main::QueryResult;

namespace {

struct Failure : std::runtime_error {
    using std::runtime_error::runtime_error;
};

// Runs `query` (possibly several statements) and returns the rows of the last result.
std::vector<std::string> run(Connection& conn, const std::string& query) {
    auto result = conn.query(query);
    std::vector<std::string> rows;
    for (auto* current = result.get(); current;
        current = current->hasNextQueryResult() ? current->getNextQueryResult() : nullptr) {
        if (!current->isSuccess()) {
            throw Failure("query failed: " + current->getErrorMessage() + "\n  query: " + query);
        }
        rows.clear();
        while (current->hasNext()) {
            auto tuple = current->getNext();
            rows.push_back(tuple->toString(std::vector<uint32_t>(tuple->len(), 0)));
        }
    }
    return rows;
}

std::string join(const std::vector<std::string>& rows) {
    std::string result;
    for (const auto& row : rows) {
        result += "    " + row + "\n";
    }
    return result;
}

void expectRows(const std::string& what, std::vector<std::string> actual,
    std::vector<std::string> expected, bool checkOrder) {
    if (!checkOrder) {
        std::ranges::sort(actual);
        std::ranges::sort(expected);
    }
    if (actual != expected) {
        throw Failure(what + ": result mismatch\n  expected:\n" + join(expected) + "  actual:\n" +
                      join(actual));
    }
}

std::unique_ptr<Database> openDatabase() {
    lbug::main::SystemConfig config;
    config.bufferPoolSize = 1ull << 30;
    return std::make_unique<Database>(":memory:", config);
}

void loadExtension(Connection& conn, const std::string& extension) {
    run(conn, "LOAD EXTENSION '" + extension + "';");
}

std::string readFile(const fs::path& path) {
    std::ifstream in{path};
    if (!in) {
        throw Failure("cannot read " + path.string());
    }
    std::stringstream buffer;
    buffer << in.rdbuf();
    return buffer.str();
}

// ---------------------------------------------------------------------------------------------
// Smoke test
// ---------------------------------------------------------------------------------------------

const char* SMOKE_SCHEMA = R"(
CREATE NODE TABLE Person(id INT64, name STRING, age INT32, score DOUBLE, active BOOL, born DATE,
    PRIMARY KEY(id));
CREATE NODE TABLE City(id INT64, name STRING, PRIMARY KEY(id));
CREATE REL TABLE knows(FROM Person TO Person, since INT64, note STRING);
CREATE REL TABLE livesIn(FROM Person TO City);
CREATE (:Person {id: 10, name: 'Alice', age: 30, score: 1.5, active: true, born: date('1994-01-02')}),
       (:Person {id: 20, name: 'Bob', age: 40, score: 2.25, active: false}),
       (:Person {id: 30, name: 'Carol'}),
       (:Person {id: 40, name: 'Dan', age: 22, born: date('2002-12-31')}),
       (:Person {id: 50, name: 'Eve', age: 35}),
       (:Person {id: 60, name: 'Frank', age: 50});
CREATE (:City {id: 1, name: 'Paris'}), (:City {id: 2, name: 'Berlin'}), (:City {id: 3, name: 'Rome'});
MATCH (a:Person {id: 10}), (b:Person {id: 20}) CREATE (a)-[:knows {since: 2001, note: 'x'}]->(b);
MATCH (a:Person {id: 10}), (b:Person {id: 30}) CREATE (a)-[:knows {since: 2002}]->(b);
MATCH (a:Person {id: 10}), (b:Person {id: 40}) CREATE (a)-[:knows {since: 2003}]->(b);
MATCH (a:Person {id: 10}), (b:Person {id: 50}) CREATE (a)-[:knows {since: 2004, note: 'y'}]->(b);
MATCH (a:Person {id: 10}), (b:Person {id: 20}) CREATE (a)-[:knows {since: 2005, note: 'parallel'}]->(b);
MATCH (a:Person {id: 30}), (b:Person {id: 20}) CREATE (a)-[:knows {since: 2006}]->(b);
MATCH (a:Person {id: 40}), (b:Person {id: 10}) CREATE (a)-[:knows]->(b);
MATCH (a:Person {id: 50}), (b:Person {id: 50}) CREATE (a)-[:knows {since: 2007, note: 'self'}]->(b);
MATCH (a:Person {id: 60}), (b:Person {id: 40}) CREATE (a)-[:knows {since: 2008}]->(b);
MATCH (a:Person), (c:City {id: 1}) WHERE a.id <= 20 CREATE (a)-[:livesIn]->(c);
MATCH (a:Person), (c:City {id: 2}) WHERE a.id > 20 AND a.id < 60 CREATE (a)-[:livesIn]->(c);
)";

const std::vector<std::string> SMOKE_QUERIES = {
    "MATCH (p:Person) RETURN p.id, p.name, p.age, p.score, p.active, p.born",
    "MATCH (c:City) RETURN c.id, c.name",
    "MATCH (p:Person) RETURN count(*)",
    "MATCH (p:Person) WHERE p.age IS NULL RETURN p.name",
    "MATCH (p:Person {id: 40}) RETURN p.name",
    "MATCH (a:Person)-[k:knows]->(b:Person) RETURN a.id, b.id, k.since, k.note",
    "MATCH (a:Person)<-[k:knows]-(b:Person) RETURN a.id, b.id, k.since, k.note",
    "MATCH (a:Person)-[k:knows]-(b:Person) RETURN a.id, b.id, k.since",
    "MATCH (a:Person {id: 10})-[:knows]->(b) RETURN b.name",
    "MATCH (a:Person {id: 20})<-[:knows]-(b) RETURN b.name",
    "MATCH (a:Person)-[:knows]->(b:Person)-[:knows]->(c:Person) RETURN a.id, b.id, c.id",
    "MATCH (a:Person {id: 60})-[:knows*1..3]->(b:Person) RETURN b.id, count(*)",
    "MATCH (a:Person {id: 20})<-[:knows*1..2]-(b:Person) RETURN b.id, count(*)",
    "MATCH (a:Person {id: 60})-[:knows*1..2]-(b:Person) RETURN b.id, count(*)",
    "MATCH p = (a:Person {id: 60})-[:knows* SHORTEST 1..5]->(b:Person {id: 20}) RETURN length(p)",
    "MATCH (a:Person)-[:livesIn]->(c:City) RETURN c.name, count(*)",
    "MATCH (c:City)<-[:livesIn]-(a:Person) RETURN c.name, list_sort(collect(a.name))",
    "MATCH (c:City) OPTIONAL MATCH (c)<-[:livesIn]-(a) RETURN c.name, count(a)",
    "MATCH (a:Person)-[e]->(b) RETURN label(e), count(*)",
    "MATCH (a:Person)<-[e:knows|livesIn]-(b) RETURN a.id, count(*)",
    "MATCH ()-[k:knows]->() RETURN count(*), sum(k.since)",
    // REL IDs must agree between FWD and BWD scans of the same edge.
    "MATCH (a:Person)-[e:knows]->(b:Person)<-[f:knows]-(c:Person) WHERE id(e) = id(f) "
    "RETURN a.id, b.id, c.id, e.since",
    "MATCH (a:Person)-[e:knows]->(b:Person) WITH id(e) AS i RETURN count(DISTINCT i)",
    "MATCH (a:Person)<-[e:knows]-(b:Person) WITH id(e) AS i RETURN count(DISTINCT i)",
    "MATCH (a:Person) WHERE NOT EXISTS { MATCH (a)-[:knows]->() } RETURN a.name",
};

void smokeTest(const std::string& extension, const fs::path& workDir) {
    std::cout << "[smoke] native graph -> GraphAr -> attached graph" << std::endl;
    const auto outDir = workDir / "smoke";
    fs::remove_all(outDir);

    auto nativeDB = openDatabase();
    Connection native{nativeDB.get()};
    loadExtension(native, extension);
    run(native, SMOKE_SCHEMA);
    auto exported = run(native, "CALL graphar_export('" + outDir.string() +
                                    "', 'smoke', vertex_chunk_size := 2, edge_chunk_size := 2);");
    expectRows("export summary", exported,
        {"NODE|Person|6|" + (outDir / "smoke.graph.yml").string(),
            "NODE|City|3|" + (outDir / "smoke.graph.yml").string(),
            "REL|Person_knows_Person|9|" + (outDir / "smoke.graph.yml").string(),
            "REL|Person_livesIn_City|5|" + (outDir / "smoke.graph.yml").string()},
        false);

    auto garDB = openDatabase();
    Connection gar{garDB.get()};
    loadExtension(gar, extension);
    auto attached =
        run(gar, "CALL graphar_attach('" + (outDir / "smoke.graph.yml").string() + "');");
    expectRows("attach summary", attached,
        {"NODE|Person|Person", "NODE|City|City", "REL|knows|Person_knows_Person",
            "REL|livesIn|Person_livesIn_City"},
        false);

    for (const auto& query : SMOKE_QUERIES) {
        expectRows(query, run(gar, query), run(native, query), false);
    }
    // Writes are rejected.
    auto insert = gar.query("CREATE (:City {id: 9, name: 'Nope'})");
    if (insert->isSuccess()) {
        throw Failure("insert into a GraphAr-backed table unexpectedly succeeded");
    }
    std::cout << "[smoke] " << SMOKE_QUERIES.size() << " queries match" << std::endl;
}

// ---------------------------------------------------------------------------------------------
// LDBC
// ---------------------------------------------------------------------------------------------

struct TestStatement {
    std::string name;
    std::string query;
    std::vector<std::string> expected;
    bool checkOrder = false;
    bool checkRows = true; // false for `---- ok` (statement must only succeed)
};

// Parses the subset of Ladybug's .test format used by the LDBC interactive test files.
std::vector<TestStatement> parseTestFile(const fs::path& path) {
    std::vector<TestStatement> statements;
    std::istringstream in{readFile(path)};
    std::string line;
    std::string name;
    bool checkOrder = false;
    while (std::getline(in, line)) {
        if (line.starts_with("-LOG")) {
            name = line.substr(5);
        } else if (line.starts_with("-CHECK_ORDER")) {
            checkOrder = true;
        } else if (line.starts_with("-STATEMENT")) {
            TestStatement statement;
            statement.name = name;
            statement.checkOrder = checkOrder;
            statement.query = line.substr(10);
            while (std::getline(in, line) && !line.starts_with("----")) {
                statement.query += "\n" + line;
            }
            const auto answer = line.substr(5);
            statement.checkRows = answer != "ok";
            if (statement.checkRows) {
                const auto numRows = std::stoul(answer);
                for (auto i = 0u; i < numRows && std::getline(in, line); ++i) {
                    statement.expected.push_back(line);
                }
            }
            statements.push_back(std::move(statement));
            checkOrder = false;
        }
    }
    return statements;
}

std::string withDataDir(const std::string& script, const fs::path& dataDir) {
    return std::regex_replace(script, std::regex{R"(FROM\s+\"([^\"/][^\"]*)\")"},
        "FROM \"" + dataDir.string() + "/$1\"");
}

double secondsSince(std::chrono::steady_clock::time_point start) {
    return std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
}

void ldbcTest(const std::string& extension, const fs::path& workDir, const fs::path& dataDir,
    const fs::path& queriesDir) {
    const auto outDir = workDir / "ldbc-sf01";
    fs::remove_all(outDir);

    auto start = std::chrono::steady_clock::now();
    auto nativeDB = openDatabase();
    Connection native{nativeDB.get()};
    loadExtension(native, extension);
    run(native, readFile(dataDir / "schema.cypher"));
    run(native, withDataDir(readFile(dataDir / "copy.cypher"), dataDir));
    std::cout << "[ldbc] loaded LDBC SF0.1 CSV into Ladybug in " << secondsSince(start) << "s"
              << std::endl;

    start = std::chrono::steady_clock::now();
    auto exported = run(native, "CALL graphar_export('" + outDir.string() +
                                    "', 'ldbc', vertex_chunk_size := 4096, "
                                    "edge_chunk_size := 16384);");
    std::cout << "[ldbc] exported to GraphAr in " << secondsSince(start) << "s:\n"
              << join(exported);
    // Every exported count must match the native table.
    for (const auto& row : exported) {
        std::vector<std::string> fields;
        std::stringstream ss{row};
        for (std::string field; std::getline(ss, field, '|');) {
            fields.push_back(field);
        }
        std::string countQuery;
        if (fields[0] == "NODE") {
            countQuery = "MATCH (n:`" + fields[1] + "`) RETURN count(*)";
        } else {
            // <src>_<rel>_<dst>: rel names may contain '_', node names do not (LDBC).
            const auto first = fields[1].find('_');
            const auto last = fields[1].rfind('_');
            countQuery = "MATCH (:`" + fields[1].substr(0, first) + "`)-[e:`" +
                         fields[1].substr(first + 1, last - first - 1) + "`]->(:`" +
                         fields[1].substr(last + 1) + "`) RETURN count(*)";
        }
        expectRows("count of " + fields[1], {fields[2]}, run(native, countQuery), true);
    }

    start = std::chrono::steady_clock::now();
    auto garDB = openDatabase();
    Connection gar{garDB.get()};
    loadExtension(gar, extension);
    run(gar, "CALL graphar_attach('" + (outDir / "ldbc.graph.yml").string() + "');");
    std::cout << "[ldbc] attached GraphAr graph in " << secondsSince(start) << "s" << std::endl;

    for (const auto* file : {"interactive_short.test", "interactive_complex.test"}) {
        for (const auto& statement : parseTestFile(queriesDir / file)) {
            start = std::chrono::steady_clock::now();
            auto actual = run(gar, statement.query);
            const auto elapsed = secondsSince(start);
            if (statement.checkRows) {
                expectRows(std::string{file} + " " + statement.name, actual, statement.expected,
                    statement.checkOrder);
            }
            std::cout << "[ldbc] " << file << " " << statement.name << ": " << actual.size()
                      << " rows OK (" << elapsed << "s)" << std::endl;
        }
    }
}

// ---------------------------------------------------------------------------------------------
// Interop with data written by other GraphAr implementations
// ---------------------------------------------------------------------------------------------

void interopTest(const std::string& extension, const fs::path& testingDir) {
    const auto graph = testingDir / "ldbc_sample" / "parquet" / "ldbc_sample.graph.yml";
    auto db = openDatabase();
    Connection conn{db.get()};
    loadExtension(conn, extension);
    run(conn, "CALL graphar_attach('" + graph.string() + "');");
    auto check = [&](const std::string& query, std::vector<std::string> expected) {
        expectRows(query, run(conn, query), std::move(expected), true);
    };
    check("MATCH (p:person) RETURN count(*), count(DISTINCT p.id)", {"903|903"});
    check("MATCH (p:person) WHERE p.id = 933 RETURN p.firstName, p.lastName, p.gender",
        {"Mahinda|Perera|male"});
    check("MATCH (a:person)-[k:knows]->(b:person) RETURN count(*), count(DISTINCT id(k))",
        {"6626|6626"});
    check("MATCH (a:person)<-[k:knows]-(b:person) RETURN count(*), count(DISTINCT id(k))",
        {"6626|6626"});
    check("MATCH (a:person)-[e:knows]->(b:person)<-[f:knows]-(c:person) WHERE id(e) = id(f) "
          "RETURN count(*), sum(CASE WHEN a.id = c.id THEN 1 ELSE 0 END)",
        {"6626|6626"});
    // The same edges, with the same properties, through either adjacency list.
    const auto fwd = run(conn, "MATCH (a:person)-[k:knows]->(b:person) "
                               "RETURN a.id, b.id, k.creationDate");
    expectRows("ordered_by_dest vs ordered_by_source",
        run(conn, "MATCH (b:person)<-[k:knows]-(a:person) RETURN a.id, b.id, k.creationDate"), fwd,
        false);
    std::cout << "[interop] graphar-testing ldbc_sample attached and verified" << std::endl;
}

} // namespace

int main(int argc, char* argv[]) {
    std::map<std::string, std::string> args;
    for (int i = 1; i + 1 < argc; i += 2) {
        args[argv[i]] = argv[i + 1];
    }
    if (!args.contains("--extension") || !args.contains("--work-dir")) {
        std::cerr << "usage: graphar_extension_test --extension <path> --work-dir <dir> "
                     "[--ldbc-data <dir>] [--ldbc-queries <dir>] [--graphar-testing <dir>]\n";
        return 1;
    }
    const fs::path workDir = fs::absolute(args["--work-dir"]);
    fs::create_directories(workDir);
    try {
        smokeTest(args["--extension"], workDir);
        if (args.contains("--ldbc-data") &&
            fs::exists(fs::path{args["--ldbc-data"]} / "schema.cypher")) {
            ldbcTest(args["--extension"], workDir, fs::absolute(args["--ldbc-data"]),
                args["--ldbc-queries"]);
        } else {
            std::cout << "[ldbc] skipped: no LDBC SF0.1 CSV data (see README.md)" << std::endl;
        }
        if (args.contains("--graphar-testing") &&
            fs::exists(fs::path{args["--graphar-testing"]} / "ldbc_sample")) {
            interopTest(args["--extension"], fs::absolute(args["--graphar-testing"]));
        } else {
            std::cout << "[interop] skipped: no graphar-testing data (see README.md)" << std::endl;
        }
    } catch (const std::exception& e) {
        std::cerr << "FAILED: " << e.what() << std::endl;
        return 1;
    }
    std::cout << "graphar extension test passed" << std::endl;
    return 0;
}
