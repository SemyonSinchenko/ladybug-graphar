// GraphAr v2 read-write storage for Ladybug (POC).
//
// ATTACH '<dataset dir>' AS g (DBTYPE graphar) exposes a GraphAr v2 dataset as a
// writable attached database. The operators (scan, extend, CREATE, SET, DELETE,
// MERGE, COPY FROM) are adapted from Ladybug's reference writable storage
// extension (test/storage/writable_storage_extension_test.cpp, MIT License,
// Copyright (c) 2022-2025 Kuzu Inc. / LadybugDB). The in-memory "store" of the
// reference implementation is replaced by a GraphAr v2 dataset: a transaction
// pins the latest GraphAr snapshot (materialized in memory), and a commit
// diffs the working copy against it and publishes a new GraphAr snapshot via
// libgraphar (optimistic, create-if-absent commit).
#include <algorithm>
#include <atomic>
#include <map>
#include <filesystem>
#include <fstream>
#include <memory>
#include <mutex>
#include <string>
#include <unordered_map>
#include <vector>

#include "binder/bound_attach_info.h"
#include "binder/copy/bound_copy_from.h"
#include "binder/ddl/bound_alter_info.h"
#include "binder/ddl/bound_create_table_info.h"
#include "binder/expression/node_expression.h"
#include "binder/expression/property_expression.h"
#include "binder/expression/rel_expression.h"
#include "catalog/catalog.h"
#include "catalog/catalog_entry/node_table_catalog_entry.h"
#include "catalog/catalog_entry/rel_group_catalog_entry.h"
#include "common/enums/extend_direction.h"
#include "common/exception/runtime.h"
#include "common/string_utils.h"
#include "common/types/value/value.h"
#include "expression_evaluator/expression_evaluator.h"
#include "main/attached_database.h"
#include "main/client_context.h"
#include "main/database.h"
#include "main/lbug.h"
#include "main/query_result/materialized_query_result.h"
#include "parser/ddl/drop_info.h"
#include "planner/operator/extend/logical_extend.h"
#include "planner/operator/persistent/logical_copy_from.h"
#include "planner/operator/persistent/logical_delete.h"
#include "planner/operator/persistent/logical_insert.h"
#include "planner/operator/persistent/logical_merge.h"
#include "planner/operator/persistent/logical_set.h"
#include "planner/operator/scan/logical_scan_node_table.h"
#include "processor/execution_context.h"
#include "processor/expression_mapper.h"
#include "processor/operator/physical_operator.h"
#include "processor/operator/sink.h"
#include "processor/plan_mapper.h"
#include "processor/result/factorized_table_util.h"
#include "storage/buffer_manager/memory_manager.h"
#include "storage/storage_extension.h"
#include "transaction/storage_transaction.h"
#include "transaction/transaction_context.h"
#include <format>

#include "arrow/api.h"
#include "common/constants.h"
#include "graphar/types.h"
#include "graphar/v2/v2.h"
#include "graphar_functions.h"

using namespace lbug::binder;
using namespace lbug::catalog;
using namespace lbug::common;
using namespace lbug::evaluator;
using namespace lbug::main;
using namespace lbug::parser;
using namespace lbug::planner;
using namespace lbug::processor;
using namespace lbug::storage;
using namespace lbug::transaction;

namespace lbug {
namespace graphar_extension {
namespace {

// ---------------------------------------------------------------------------
// In-memory snapshot-versioned graph storage extension (reference test engine)
// Models DuckDB / Iceberg / GraphAr snapshot isolation:
// - Immutable snapshots with atomic HEAD swap on commit (conflict detection)
// - Extension-owned Catalog (node & rel tables, DDL)
// - Extension-owned StorageTransactionManager & StorageTransaction
// - Scans & rel extends receiving the extension's transaction (RYW + isolation)
// - DML operators for CREATE, SET, DELETE, DETACH DELETE, MERGE, COPY FROM
// ---------------------------------------------------------------------------

struct MockNodeRow {
    offset_t offset = 0;
    bool deleted = false;
    std::vector<Value> props;

    MockNodeRow copy() const {
        MockNodeRow r;
        r.offset = offset;
        r.deleted = deleted;
        r.props.reserve(props.size());
        for (const auto& v : props) {
            r.props.push_back(v);
        }
        return r;
    }
};

struct MockRelRow {
    offset_t offset = 0;
    offset_t srcOffset = 0;
    offset_t dstOffset = 0;
    table_id_t srcTableID = INVALID_TABLE_ID;
    table_id_t dstTableID = INVALID_TABLE_ID;
    bool deleted = false;
    std::vector<Value> props; // excludes internal _ID at index 0

    MockRelRow copy() const {
        MockRelRow r;
        r.offset = offset;
        r.srcOffset = srcOffset;
        r.dstOffset = dstOffset;
        r.srcTableID = srcTableID;
        r.dstTableID = dstTableID;
        r.deleted = deleted;
        r.props.reserve(props.size());
        for (const auto& v : props) {
            r.props.push_back(v);
        }
        return r;
    }
};

struct MockNodeTableData {
    std::unique_ptr<NodeTableCatalogEntry> entry;
    std::vector<MockNodeRow> rows;
    std::unordered_map<std::string, offset_t> pkToOffset;
    std::string garType; // GraphAr vertex type (empty: created in this transaction)

    MockNodeTableData copy(Catalog* owningCatalog) const {
        MockNodeTableData out;
        out.garType = garType;
        auto cloned = entry->copy();
        out.entry = std::unique_ptr<NodeTableCatalogEntry>(
            static_cast<NodeTableCatalogEntry*>(cloned.release()));
        out.entry->setOID(entry->getOID());
        out.entry->setOwningCatalog(owningCatalog);
        out.rows.reserve(rows.size());
        for (const auto& r : rows) {
            out.rows.push_back(r.copy());
        }
        out.pkToOffset = pkToOffset;
        return out;
    }
};

// Adjacency index over MockRelTableData::rows (src/dst offsets never change after insert).
struct RelIndex {
    std::mutex mtx;
    size_t indexedRows = 0;
    std::unordered_map<offset_t, std::vector<uint32_t>> fwd, bwd;
};

struct MockRelTableData {
    std::unique_ptr<RelGroupCatalogEntry> entry;
    std::vector<MockRelRow> rows;
    std::string garKey; // GraphAr edge key <src>_<edge>_<dst> (empty: created in this txn)
    std::shared_ptr<RelIndex> index = std::make_shared<RelIndex>();

    // Rows adjacent to `offset` (fwd: as source, otherwise as destination). Thread-safe.
    std::vector<uint32_t> adjacent(offset_t offset, bool fwd) const {
        std::lock_guard lck{index->mtx};
        for (auto i = index->indexedRows; i < rows.size(); ++i) {
            index->fwd[rows[i].srcOffset].push_back(static_cast<uint32_t>(i));
            index->bwd[rows[i].dstOffset].push_back(static_cast<uint32_t>(i));
        }
        index->indexedRows = rows.size();
        auto& m = fwd ? index->fwd : index->bwd;
        auto it = m.find(offset);
        return it == m.end() ? std::vector<uint32_t>{} : it->second;
    }

    MockRelTableData copy(Catalog* owningCatalog) const {
        MockRelTableData out;
        out.garKey = garKey;
        auto cloned = entry->copy();
        out.entry = std::unique_ptr<RelGroupCatalogEntry>(
            static_cast<RelGroupCatalogEntry*>(cloned.release()));
        out.entry->setOID(entry->getOID());
        out.entry->setOwningCatalog(owningCatalog);
        out.rows.reserve(rows.size());
        for (const auto& r : rows) {
            out.rows.push_back(r.copy());
        }
        return out;
    }
};

struct MockSnapshot {
    uint64_t version = 0;
    table_id_t nextTableID = 0;
    std::unordered_map<table_id_t, MockNodeTableData> nodeTables;
    std::unordered_map<table_id_t, MockRelTableData> relTables;

    std::shared_ptr<MockSnapshot> clone(Catalog* owningCatalog) const {
        auto snap = std::make_shared<MockSnapshot>();
        snap->version = version;
        snap->nextTableID = nextTableID;
        for (const auto& [id, t] : nodeTables) {
            snap->nodeTables.emplace(id, t.copy(owningCatalog));
        }
        for (const auto& [id, t] : relTables) {
            snap->relTables.emplace(id, t.copy(owningCatalog));
        }
        return snap;
    }

    TableCatalogEntry* findTableByName(const std::string& name) const {
        for (const auto& [_, t] : nodeTables) {
            if (StringUtils::caseInsensitiveEquals(t.entry->getName(), name)) {
                return t.entry.get();
            }
        }
        for (const auto& [_, t] : relTables) {
            if (StringUtils::caseInsensitiveEquals(t.entry->getName(), name)) {
                return t.entry.get();
            }
        }
        return nullptr;
    }

    TableCatalogEntry* findTableByID(table_id_t id) const {
        if (auto it = nodeTables.find(id); it != nodeTables.end()) {
            return it->second.entry.get();
        }
        if (auto it = relTables.find(id); it != relTables.end()) {
            return it->second.entry.get();
        }
        return nullptr;
    }
};

struct MockStoreMetrics {
    std::atomic<uint64_t> beginCount{0};
    std::atomic<uint64_t> commitCount{0};
    std::atomic<uint64_t> rollbackCount{0};
    std::atomic<uint64_t> checkpointCount{0};
    std::atomic<uint64_t> detachCount{0};
};

// ---------------------------------------------------------------------------
// GraphAr <-> Ladybug values
// ---------------------------------------------------------------------------

static LogicalType garToLbugType(const graphar::DataType& t) {
    auto name = t.ToTypeName();
    if (name == "bool") return LogicalType::BOOL();
    if (name == "int32") return LogicalType::INT32();
    if (name == "int64") return LogicalType::INT64();
    if (name == "float") return LogicalType::FLOAT();
    if (name == "double") return LogicalType::DOUBLE();
    if (name == "string") return LogicalType::STRING();
    if (name == "date") return LogicalType::DATE();
    if (name == "timestamp") return LogicalType::TIMESTAMP();
    throw RuntimeException("GraphAr type not supported by the POC: " + name);
}

static std::shared_ptr<graphar::DataType> lbugToGarType(const LogicalType& t) {
    switch (t.getLogicalTypeID()) {
    case LogicalTypeID::BOOL:
        return graphar::boolean();
    case LogicalTypeID::INT8:
    case LogicalTypeID::INT16:
    case LogicalTypeID::INT32:
    case LogicalTypeID::UINT8:
    case LogicalTypeID::UINT16:
        return graphar::int32();
    case LogicalTypeID::INT64:
    case LogicalTypeID::SERIAL:
    case LogicalTypeID::UINT32:
    case LogicalTypeID::UINT64:
        return graphar::int64();
    case LogicalTypeID::FLOAT:
        return graphar::float32();
    case LogicalTypeID::DOUBLE:
        return graphar::float64();
    case LogicalTypeID::DATE:
        return graphar::date();
    case LogicalTypeID::TIMESTAMP:
        return graphar::timestamp();
    default:
        return graphar::string();
    }
}

static Value arrowToValue(const arrow::Array& a, int64_t i, const LogicalType& type) {
    if (a.IsNull(i)) {
        return Value::createNullValue(type);
    }
    switch (a.type_id()) {
    case arrow::Type::BOOL:
        return Value(static_cast<const arrow::BooleanArray&>(a).Value(i));
    case arrow::Type::INT32:
        return Value(static_cast<const arrow::Int32Array&>(a).Value(i));
    case arrow::Type::INT64:
        return Value(static_cast<const arrow::Int64Array&>(a).Value(i));
    case arrow::Type::FLOAT:
        return Value(static_cast<const arrow::FloatArray&>(a).Value(i));
    case arrow::Type::DOUBLE:
        return Value(static_cast<const arrow::DoubleArray&>(a).Value(i));
    case arrow::Type::STRING:
        return Value(LogicalType::STRING(),
            std::string(static_cast<const arrow::StringArray&>(a).GetView(i)));
    case arrow::Type::LARGE_STRING:
        return Value(LogicalType::STRING(),
            std::string(static_cast<const arrow::LargeStringArray&>(a).GetView(i)));
    case arrow::Type::DATE32:
        return Value(date_t{static_cast<const arrow::Date32Array&>(a).Value(i)});
    case arrow::Type::TIMESTAMP:
        return Value(timestamp_t{static_cast<const arrow::TimestampArray&>(a).Value(i) * 1000});
    default:
        throw RuntimeException("Arrow type not supported by the POC: " + a.type()->ToString());
    }
}

// One Arrow column from Ladybug values (type follows the Ladybug type; libgraphar casts).
static std::shared_ptr<arrow::Array> valuesToArrow(const std::vector<const Value*>& vals,
    const LogicalType& type) {
    auto fin = [](auto& b) {
        auto r = b.Finish();
        if (!r.ok()) throw RuntimeException(r.status().ToString());
        return *r;
    };
    switch (type.getLogicalTypeID()) {
    case LogicalTypeID::BOOL: {
        arrow::BooleanBuilder b;
        for (auto* v : vals) v->isNull() ? (void)b.AppendNull() : (void)b.Append(v->getValue<bool>());
        return fin(b);
    }
    case LogicalTypeID::INT8: {
        arrow::Int32Builder b;
        for (auto* v : vals) v->isNull() ? (void)b.AppendNull() : (void)b.Append(v->getValue<int8_t>());
        return fin(b);
    }
    case LogicalTypeID::INT16: {
        arrow::Int32Builder b;
        for (auto* v : vals) v->isNull() ? (void)b.AppendNull() : (void)b.Append(v->getValue<int16_t>());
        return fin(b);
    }
    case LogicalTypeID::INT32: {
        arrow::Int32Builder b;
        for (auto* v : vals) v->isNull() ? (void)b.AppendNull() : (void)b.Append(v->getValue<int32_t>());
        return fin(b);
    }
    case LogicalTypeID::INT64:
    case LogicalTypeID::SERIAL: {
        arrow::Int64Builder b;
        for (auto* v : vals) v->isNull() ? (void)b.AppendNull() : (void)b.Append(v->getValue<int64_t>());
        return fin(b);
    }
    case LogicalTypeID::FLOAT: {
        arrow::FloatBuilder b;
        for (auto* v : vals) v->isNull() ? (void)b.AppendNull() : (void)b.Append(v->getValue<float>());
        return fin(b);
    }
    case LogicalTypeID::DOUBLE: {
        arrow::DoubleBuilder b;
        for (auto* v : vals) v->isNull() ? (void)b.AppendNull() : (void)b.Append(v->getValue<double>());
        return fin(b);
    }
    case LogicalTypeID::DATE: {
        arrow::Date32Builder b;
        for (auto* v : vals) v->isNull() ? (void)b.AppendNull() : (void)b.Append(v->getValue<date_t>().days);
        return fin(b);
    }
    case LogicalTypeID::TIMESTAMP: {
        arrow::TimestampBuilder b(arrow::timestamp(arrow::TimeUnit::MILLI), arrow::default_memory_pool());
        for (auto* v : vals) v->isNull() ? (void)b.AppendNull() : (void)b.Append(v->getValue<timestamp_t>().value / 1000);
        return fin(b);
    }
    case LogicalTypeID::STRING: {
        arrow::StringBuilder b;
        for (auto* v : vals) v->isNull() ? (void)b.AppendNull() : (void)b.Append(v->getValue<std::string>());
        return fin(b);
    }
    default: {
        arrow::StringBuilder b;
        for (auto* v : vals) v->isNull() ? (void)b.AppendNull() : (void)b.Append(v->toString());
        return fin(b);
    }
    }
}

// ---------------------------------------------------------------------------
// GraphAr v2-backed store
// ---------------------------------------------------------------------------

struct MockSnapshot;
class GarStore {
public:
    explicit GarStore(std::shared_ptr<graphar::v2::Dataset> ds) : ds{std::move(ds)} {}

    // Latest GraphAr snapshot, materialized (cached until another commit appears).
    std::shared_ptr<const MockSnapshot> pinSnapshot() {
        auto latest = ds->Latest();
        std::lock_guard lck{mtx};
        if (!head || static_cast<int64_t>(head->version) != latest) {
            head = load(latest);
        }
        return head;
    }

    // Publish `next` (derived from `base`) as a new GraphAr snapshot.
    void atomicSwap(const std::shared_ptr<const MockSnapshot>& base,
        std::shared_ptr<MockSnapshot> next);

    void compact() {
        ds->Compact("ladybug");
    }

    graphar::v2::Dataset& dataset() { return *ds; }
    MockStoreMetrics metrics;

private:
    std::shared_ptr<MockSnapshot> load(int64_t id);

    std::shared_ptr<graphar::v2::Dataset> ds;
    std::mutex mtx;
    std::shared_ptr<const MockSnapshot> head;
};

using MockGraphStore = GarStore;

struct MockExtensionInfo final : StorageExtensionInfo {
    std::mutex mtx;
    std::unordered_map<std::string, std::shared_ptr<MockGraphStore>> stores;

    std::shared_ptr<MockGraphStore> getOrCreateStore(const std::string& path) {
        std::lock_guard lck{mtx};
        auto abs = std::filesystem::absolute(path).string();
        auto& ptr = stores[abs];
        if (!ptr) {
            auto name = std::filesystem::path(abs).filename().string();
            if (name.empty()) {
                name = "graph";
            }
            ptr = std::make_shared<MockGraphStore>(graphar::v2::Dataset::OpenOrCreate(abs, name));
        }
        return ptr;
    }
};

// Helper to serialize a PK value for uniqueness indexing inside MockNodeTableData.
static std::string valueKey(const Value& v) {
    return v.toString();
}

static std::string pkNameOf(const graphar::VertexInfo& vi) {
    for (const auto& pg : vi.GetPropertyGroups()) {
        for (const auto& p : pg->GetProperties()) {
            if (p.is_primary) {
                return p.name;
            }
        }
    }
    // POC: no primary key declared -> use the first property.
    return vi.GetPropertyGroups().at(0)->GetProperties().at(0).name;
}

std::shared_ptr<MockSnapshot> GarStore::load(int64_t id) {
    namespace v2 = graphar::v2;
    auto gsnap = ds->Load(id);
    auto out = std::make_shared<MockSnapshot>();
    out->version = static_cast<uint64_t>(id);
    table_id_t tid = 0;
    std::map<std::string, table_id_t> vertexTableIDs;
    std::vector<std::shared_ptr<graphar::VertexInfo>> vinfos(gsnap->info->GetVertexInfos().begin(),
        gsnap->info->GetVertexInfos().end());
    std::sort(vinfos.begin(), vinfos.end(),
        [](const auto& a, const auto& b) { return a->GetType() < b->GetType(); });
    for (const auto& vi : vinfos) {
        auto entry = std::make_unique<NodeTableCatalogEntry>(vi->GetType(), pkNameOf(*vi));
        entry->setOID(tid);
        std::vector<LogicalType> types;
        for (const auto& pg : vi->GetPropertyGroups()) {
            for (const auto& p : pg->GetProperties()) {
                types.push_back(garToLbugType(*p.type));
                entry->addProperty(PropertyDefinition(ColumnDefinition(p.name, types.back().copy())));
            }
        }
        MockNodeTableData data;
        data.garType = vi->GetType();
        std::vector<int64_t> deleted;
        auto table = v2::ReadVertices(*ds, *gsnap, vi->GetType(), true, &deleted);
        auto pkID = entry->getPrimaryKeyID();
        data.rows.resize(table->num_rows());
        for (int64_t i = 0; i < table->num_rows(); ++i) {
            data.rows[i].offset = i;
        }
        for (int c = 1; c < table->num_columns(); ++c) {
            for (const auto& chunk : table->column(c)->chunks()) {
                (void)chunk;
            }
            if (table->num_rows() == 0) {
                break;
            }
            auto arr = table->column(c)->chunk(0);
            for (int64_t i = 0; i < table->num_rows(); ++i) {
                data.rows[i].props.push_back(arrowToValue(*arr, i, types[c - 1]));
            }
        }
        for (auto d : deleted) {
            data.rows[d].deleted = true;
        }
        for (const auto& row : data.rows) {
            if (!row.deleted) {
                data.pkToOffset.emplace(valueKey(row.props[pkID]), row.offset);
            }
        }
        data.entry = std::move(entry);
        vertexTableIDs[vi->GetType()] = tid;
        out->nodeTables.emplace(tid, std::move(data));
        ++tid;
    }
    std::vector<std::shared_ptr<graphar::EdgeInfo>> einfos(gsnap->info->GetEdgeInfos().begin(),
        gsnap->info->GetEdgeInfos().end());
    std::sort(einfos.begin(), einfos.end(), [](const auto& a, const auto& b) {
        return v2::EdgeKey(a->GetSrcType(), a->GetEdgeType(), a->GetDstType()) <
               v2::EdgeKey(b->GetSrcType(), b->GetEdgeType(), b->GetDstType());
    });
    std::map<std::string, int> labelUses;
    for (const auto& ei : einfos) {
        labelUses[ei->GetEdgeType()]++;
    }
    for (const auto& ei : einfos) {
        auto key = v2::EdgeKey(ei->GetSrcType(), ei->GetEdgeType(), ei->GetDstType());
        // Rel table name: the edge label if unique, otherwise the full triplet key.
        auto name = labelUses[ei->GetEdgeType()] == 1 ? ei->GetEdgeType() : key;
        auto srcTid = vertexTableIDs.at(ei->GetSrcType());
        auto dstTid = vertexTableIDs.at(ei->GetDstType());
        std::vector<RelTableCatalogInfo> infos;
        infos.emplace_back(NodeTableIDPair{srcTid, dstTid}, tid);
        auto entry = std::make_unique<RelGroupCatalogEntry>(name, RelMultiplicity::MANY,
            RelMultiplicity::MANY, ExtendDirection::BOTH, std::move(infos));
        entry->setOID(tid);
        entry->addProperty(
            PropertyDefinition(ColumnDefinition(InternalKeyword::ID, LogicalType::INTERNAL_ID())));
        std::vector<LogicalType> types;
        for (const auto& pg : ei->GetPropertyGroups()) {
            for (const auto& p : pg->GetProperties()) {
                types.push_back(garToLbugType(*p.type));
                entry->addProperty(PropertyDefinition(ColumnDefinition(p.name, types.back().copy())));
            }
        }
        MockRelTableData data;
        data.garKey = key;
        auto table = v2::ReadEdges(*ds, *gsnap, key);
        if (table->num_rows() > 0) {
            auto srcs = std::static_pointer_cast<arrow::Int64Array>(table->column(0)->chunk(0));
            auto dsts = std::static_pointer_cast<arrow::Int64Array>(table->column(1)->chunk(0));
            data.rows.resize(table->num_rows());
            for (int64_t i = 0; i < table->num_rows(); ++i) {
                auto& r = data.rows[i];
                r.offset = i;
                r.srcOffset = srcs->Value(i);
                r.dstOffset = dsts->Value(i);
                r.srcTableID = srcTid;
                r.dstTableID = dstTid;
            }
            for (int c = 2; c < table->num_columns(); ++c) {
                auto arr = table->column(c)->chunk(0);
                for (int64_t i = 0; i < table->num_rows(); ++i) {
                    data.rows[i].props.push_back(arrowToValue(*arr, i, types[c - 2]));
                }
            }
        }
        data.entry = std::move(entry);
        out->relTables.emplace(tid, std::move(data));
        ++tid;
    }
    out->nextTableID = tid;
    return out;
}

static std::vector<graphar::Property> garProps(const TableCatalogEntry& entry, bool isNode) {
    std::vector<graphar::Property> props;
    std::string pk;
    if (isNode) {
        pk = entry.constCast<NodeTableCatalogEntry>().getPrimaryKeyName();
    }
    for (const auto& def : entry.getProperties()) {
        if (def.getName() == InternalKeyword::ID) {
            continue;
        }
        props.emplace_back(def.getName(), lbugToGarType(def.getType()), def.getName() == pk,
            def.getName() != pk);
    }
    return props;
}

static std::shared_ptr<arrow::Table> rowsToArrow(const TableCatalogEntry& entry,
    const std::vector<const std::vector<Value>*>& rows, size_t propOffset,
    const std::vector<std::shared_ptr<arrow::Field>>& leading,
    std::vector<std::shared_ptr<arrow::Array>> leadingCols) {
    std::vector<std::shared_ptr<arrow::Field>> fields = leading;
    std::vector<std::shared_ptr<arrow::Array>> cols = std::move(leadingCols);
    size_t i = 0;
    for (const auto& def : entry.getProperties()) {
        if (def.getName() == InternalKeyword::ID) {
            continue;
        }
        std::vector<const Value*> vals;
        vals.reserve(rows.size());
        for (const auto* r : rows) {
            vals.push_back(&(*r)[i]);
        }
        auto arr = valuesToArrow(vals, def.getType());
        fields.push_back(arrow::field(def.getName(), arr->type()));
        cols.push_back(arr);
        ++i;
    }
    (void)propOffset;
    return arrow::Table::Make(arrow::schema(fields), cols, static_cast<int64_t>(rows.size()));
}

static std::shared_ptr<arrow::Array> int64Array(const std::vector<int64_t>& v) {
    arrow::Int64Builder b;
    (void)b.AppendValues(v);
    return *b.Finish();
}

static bool sameProps(const std::vector<Value>& a, const std::vector<Value>& b) {
    if (a.size() != b.size()) {
        return false;
    }
    for (size_t i = 0; i < a.size(); ++i) {
        if (a[i].isNull() != b[i].isNull()) {
            return false;
        }
        if (!a[i].isNull() && a[i].toString() != b[i].toString()) {
            return false;
        }
    }
    return true;
}

void GarStore::atomicSwap(const std::shared_ptr<const MockSnapshot>& base,
    std::shared_ptr<MockSnapshot> next) {
    namespace v2 = graphar::v2;
    auto txn = ds->Begin(static_cast<int64_t>(base->version));
    // node table id -> GraphAr vertex type (for rel endpoints)
    std::map<table_id_t, std::string> vtype;
    // 1. new vertex types
    for (auto& [tid, t] : next->nodeTables) {
        if (t.garType.empty()) {
            t.garType = t.entry->getName();
            txn->CreateVertexType(t.garType, garProps(*t.entry, true), 4096);
        }
        vtype[tid] = t.garType;
    }
    for (const auto& [tid, t] : base->nodeTables) {
        if (!next->nodeTables.contains(tid)) {
            throw RuntimeException("POC: DROP TABLE is not supported on GraphAr");
        }
    }
    // 2. new edge types
    for (auto& [tid, t] : next->relTables) {
        if (t.garKey.empty()) {
            auto pair = t.entry->getRelEntryInfos().at(0).nodePair;
            auto src = vtype.at(pair.srcTableID);
            auto dst = vtype.at(pair.dstTableID);
            t.garKey = v2::EdgeKey(src, t.entry->getName(), dst);
            txn->CreateEdgeType(src, t.entry->getName(), dst, garProps(*t.entry, false), 4096);
        }
    }
    // 3. vertices: appends and updates
    std::map<std::string, std::vector<int64_t>> vertexDeletes;
    for (auto& [tid, t] : next->nodeTables) {
        const MockNodeTableData* b = nullptr;
        if (auto it = base->nodeTables.find(tid); it != base->nodeTables.end()) {
            b = &it->second;
        }
        size_t baseRows = b ? b->rows.size() : 0;
        std::vector<const std::vector<Value>*> appended;
        for (size_t i = baseRows; i < t.rows.size(); ++i) {
            appended.push_back(&t.rows[i].props);
            if (t.rows[i].deleted) {
                vertexDeletes[t.garType].push_back(static_cast<int64_t>(i));
            }
        }
        if (!appended.empty()) {
            txn->AppendVertices(t.garType, rowsToArrow(*t.entry, appended, 0, {}, {}));
        }
        std::vector<int64_t> updIds;
        std::vector<const std::vector<Value>*> updRows;
        for (size_t i = 0; i < baseRows; ++i) {
            const auto& nr = t.rows[i];
            const auto& br = b->rows[i];
            if (nr.deleted && !br.deleted) {
                vertexDeletes[t.garType].push_back(static_cast<int64_t>(i));
            } else if (!nr.deleted && !sameProps(nr.props, br.props)) {
                updIds.push_back(static_cast<int64_t>(i));
                updRows.push_back(&nr.props);
            }
        }
        if (!updIds.empty()) {
            txn->UpdateVertices(t.garType, updIds, rowsToArrow(*t.entry, updRows, 0, {}, {}));
        }
    }
    // 4. edges
    for (auto& [tid, t] : next->relTables) {
        const MockRelTableData* b = nullptr;
        if (auto it = base->relTables.find(tid); it != base->relTables.end()) {
            b = &it->second;
        }
        size_t baseRows = b ? b->rows.size() : 0;
        std::vector<int64_t> addS, addD, delS, delD;
        std::vector<const std::vector<Value>*> addP, delP;
        for (size_t i = 0; i < t.rows.size(); ++i) {
            const auto& nr = t.rows[i];
            if (i >= baseRows) {
                if (!nr.deleted) {
                    addS.push_back(nr.srcOffset);
                    addD.push_back(nr.dstOffset);
                    addP.push_back(&nr.props);
                }
                continue;
            }
            const auto& br = b->rows[i];
            if (br.deleted) {
                continue;
            }
            bool del = nr.deleted;
            bool upd = !nr.deleted && !sameProps(nr.props, br.props);
            if (del || upd) {
                delS.push_back(br.srcOffset);
                delD.push_back(br.dstOffset);
                delP.push_back(&br.props);
            }
            if (upd) {
                addS.push_back(nr.srcOffset);
                addD.push_back(nr.dstOffset);
                addP.push_back(&nr.props);
            }
        }
        std::vector<std::shared_ptr<arrow::Field>> lead = {
            arrow::field(v2::kSrcCol, arrow::int64()), arrow::field(v2::kDstCol, arrow::int64())};
        if (!delS.empty()) {
            txn->DeleteEdges(t.garKey,
                rowsToArrow(*t.entry, delP, 0, lead, {int64Array(delS), int64Array(delD)}));
        }
        if (!addS.empty()) {
            txn->AppendEdges(t.garKey,
                rowsToArrow(*t.entry, addP, 0, lead, {int64Array(addS), int64Array(addD)}));
        }
    }
    // 5. vertex deletes last (DETACH DELETE already marked the edges above)
    for (const auto& [type, ids] : vertexDeletes) {
        txn->DeleteVertices(type, ids);
    }
    int64_t newId = 0;
    try {
        newId = txn->Commit("", "ladybug");
    } catch (const v2::ConflictError& e) {
        throw RuntimeException(std::string("GraphAr commit conflict: ") + e.what());
    }
    next->version = static_cast<uint64_t>(newId);
    std::lock_guard lck{mtx};
    head = std::move(next);
}

class MockStorageTransaction final : public StorageTransaction {
public:
    MockStorageTransaction(StorageTransactionManager& manager, ClientContext& context,
        Catalog* catalog, std::shared_ptr<const MockSnapshot> base)
        : StorageTransaction{manager, context}, owningCatalog{catalog},
          baseSnapshot{std::move(base)} {}

    void setReadWrite() override {
        StorageTransaction::setReadWrite();
        if (!workingSnapshot) {
            workingSnapshot = baseSnapshot->clone(owningCatalog);
        }
    }

    void setModification(DatabaseModificationType mod) override { modifications.push_back(mod); }

    const MockSnapshot& getActiveSnapshot() const {
        return workingSnapshot ? *workingSnapshot : *baseSnapshot;
    }

    MockSnapshot& getMutableSnapshot() {
        if (!workingSnapshot) {
            setReadWrite();
        }
        return *workingSnapshot;
    }

    uint64_t getBaseVersion() const { return baseSnapshot->version; }
    const std::shared_ptr<const MockSnapshot>& getBaseSnapshot() const { return baseSnapshot; }
    std::shared_ptr<MockSnapshot> takeWorkingSnapshot() { return std::move(workingSnapshot); }

    std::vector<DatabaseModificationType> modifications;

private:
    Catalog* owningCatalog;
    std::shared_ptr<const MockSnapshot> baseSnapshot;
    std::shared_ptr<MockSnapshot> workingSnapshot;
};

class MockStorageTransactionManager final : public StorageTransactionManager {
public:
    MockStorageTransactionManager(AttachedDatabase& db, Catalog& catalog,
        std::shared_ptr<MockGraphStore> store)
        : StorageTransactionManager{db}, catalog{catalog}, store{std::move(store)} {}

    std::unique_ptr<StorageTransaction> startTransaction(ClientContext& context) override {
        store->metrics.beginCount.fetch_add(1);
        return std::make_unique<MockStorageTransaction>(*this, context, &catalog,
            store->pinSnapshot());
    }

    void commitTransaction(ClientContext& /*context*/, StorageTransaction& transaction) override {
        auto& mockTx = transaction.cast<MockStorageTransaction>();
        if (!mockTx.isReadOnly()) {
            auto nextSnap = mockTx.takeWorkingSnapshot();
            if (nextSnap) {
                store->atomicSwap(mockTx.getBaseSnapshot(), std::move(nextSnap));
            }
        }
        store->metrics.commitCount.fetch_add(1);
    }

    void rollbackTransaction(StorageTransaction& /*transaction*/) override {
        store->metrics.rollbackCount.fetch_add(1);
    }

    void checkpoint(ClientContext& /*context*/, bool /*force*/) override {
        store->metrics.checkpointCount.fetch_add(1);
        store->compact();
    }

private:
    Catalog& catalog;
    std::shared_ptr<MockGraphStore> store;
};


static Value readValueFromVector(const ValueVector& vec, sel_t pos) {
    if (vec.isNull(pos)) {
        return Value::createNullValue(vec.dataType);
    }
    return *vec.getAsValue(pos);
}

static void writeValueToVector(ValueVector& vec, sel_t pos, const Value& val) {
    if (val.isNull()) {
        vec.setNull(pos, true);
    } else {
        vec.setNull(pos, false);
        vec.copyFromValue(pos, val);
    }
}

static Value evaluateSingleValue(ExpressionEvaluator& evaluator) {
    evaluator.evaluate();
    auto& vec = *evaluator.resultVector;
    auto pos = vec.state->getSelVector()[0];
    return readValueFromVector(vec, pos);
}

static Value evaluateValueAt(ExpressionEvaluator& evaluator, sel_t pos) {
    auto& vec = *evaluator.resultVector;
    auto actualPos = vec.state->isFlat() ? vec.state->getSelVector()[0] : pos;
    return readValueFromVector(vec, actualPos);
}

// ---------------------------------------------------------------------------
// Custom Physical Operators for MockStorageCatalog
// ---------------------------------------------------------------------------

class MockNodeScanOperator final : public PhysicalOperator {
public:
    MockNodeScanOperator(AttachedDatabase* db, std::vector<table_id_t> tableIDs, DataPos nodeIDPos,
        std::vector<std::string> propNames, std::vector<DataPos> propPositions, physical_op_id id,
        std::unique_ptr<OPPrintInfo> printInfo)
        : PhysicalOperator{PhysicalOperatorType::SCAN_NODE_TABLE, id, std::move(printInfo)}, db{db},
          tableIDs{std::move(tableIDs)}, nodeIDPos{nodeIDPos}, propNames{std::move(propNames)},
          propPositions{std::move(propPositions)} {}

    bool isSource() const override { return true; }
    bool isParallel() const override { return false; }

    void initLocalStateInternal(ResultSet* resultSet, ExecutionContext* /*context*/) override {
        outNodeIDVector = resultSet->getValueVector(nodeIDPos).get();
        outPropVectors.clear();
        for (const auto& pos : propPositions) {
            outPropVectors.push_back(resultSet->getValueVector(pos).get());
        }
        tableIdx = 0;
        rowIdx = 0;
    }

    bool getNextTuplesInternal(ExecutionContext* context) override {
        auto& tx =
            transaction::TransactionContext::Get(*context->clientContext)->getOrBeginAttachedTransaction(*db).cast<MockStorageTransaction>();
        const auto& snap = tx.getActiveSnapshot();
        auto& outState = outNodeIDVector->state;
        while (tableIdx < tableIDs.size()) {
            auto tableID = tableIDs[tableIdx];
            auto it = snap.nodeTables.find(tableID);
            if (it == snap.nodeTables.end()) {
                ++tableIdx;
                rowIdx = 0;
                continue;
            }
            const auto& tableData = it->second;
            sel_t outCount = 0;
            while (rowIdx < tableData.rows.size() && outCount < DEFAULT_VECTOR_CAPACITY) {
                const auto& row = tableData.rows[rowIdx++];
                if (row.deleted) {
                    continue;
                }
                outNodeIDVector->setValue<nodeID_t>(outCount, nodeID_t{row.offset, tableID});
                for (size_t i = 0; i < propNames.size(); ++i) {
                    if (tableData.entry->containsProperty(propNames[i])) {
                        auto propID = tableData.entry->getPropertyID(propNames[i]);
                        writeValueToVector(*outPropVectors[i], outCount, row.props[propID]);
                    } else {
                        outPropVectors[i]->setNull(outCount, true);
                    }
                }
                ++outCount;
            }
            if (outCount > 0) {
                outState->getSelVectorUnsafe().setSelSize(outCount);
                return true;
            }
            ++tableIdx;
            rowIdx = 0;
        }
        outState->getSelVectorUnsafe().setSelSize(0);
        return false;
    }

    std::unique_ptr<PhysicalOperator> copy() override {
        return std::make_unique<MockNodeScanOperator>(db, tableIDs, nodeIDPos, propNames,
            propPositions, id, printInfo->copy());
    }

private:
    AttachedDatabase* db;
    std::vector<table_id_t> tableIDs;
    DataPos nodeIDPos;
    std::vector<std::string> propNames;
    std::vector<DataPos> propPositions;
    ValueVector* outNodeIDVector = nullptr;
    std::vector<ValueVector*> outPropVectors;
    size_t tableIdx = 0;
    size_t rowIdx = 0;
};

class MockExtendOperator final : public PhysicalOperator {
public:
    MockExtendOperator(AttachedDatabase* db, std::vector<table_id_t> relTableIDs,
        ExtendDirection direction, DataPos inNodeIDPos, DataPos outNbrIDPos,
        std::vector<std::string> propNames, std::vector<bool> propIsInternalID,
        std::vector<DataPos> propPositions, std::unique_ptr<PhysicalOperator> child,
        physical_op_id id, std::unique_ptr<OPPrintInfo> printInfo)
        : PhysicalOperator{PhysicalOperatorType::SCAN_REL_TABLE, std::move(child), id,
              std::move(printInfo)},
          db{db}, relTableIDs{std::move(relTableIDs)}, direction{direction},
          inNodeIDPos{inNodeIDPos}, outNbrIDPos{outNbrIDPos}, propNames{std::move(propNames)},
          propIsInternalID{std::move(propIsInternalID)}, propPositions{std::move(propPositions)} {}

    bool isParallel() const override { return false; }

    void initLocalStateInternal(ResultSet* resultSet, ExecutionContext* /*context*/) override {
        inNodeIDVector = resultSet->getValueVector(inNodeIDPos).get();
        outNbrIDVector = resultSet->getValueVector(outNbrIDPos).get();
        outPropVectors.clear();
        for (const auto& pos : propPositions) {
            outPropVectors.push_back(resultSet->getValueVector(pos).get());
        }
    }

    bool getNextTuplesInternal(ExecutionContext* context) override {
        auto& tx =
            transaction::TransactionContext::Get(*context->clientContext)->getOrBeginAttachedTransaction(*db).cast<MockStorageTransaction>();
        const auto& snap = tx.getActiveSnapshot();
        auto& outState = outNbrIDVector->state;
        while (true) {
            if (pendingPos >= pending.size()) {
                pending.clear();
                pendingPos = 0;
                if (!children[0]->getNextTuple(context)) {
                    outState->getSelVectorUnsafe().setSelSize(0);
                    return false;
                }
                auto inPos = inNodeIDVector->state->getSelVector()[0];
                if (inNodeIDVector->isNull(inPos)) {
                    continue;
                }
                auto boundID = inNodeIDVector->getValue<nodeID_t>(inPos);
                for (auto relTableID : relTableIDs) {
                    auto it = snap.relTables.find(relTableID);
                    if (it == snap.relTables.end()) {
                        continue;
                    }
                    const auto& relData = it->second;
                    if (direction == ExtendDirection::FWD || direction == ExtendDirection::BOTH) {
                        for (auto ri : relData.adjacent(boundID.offset, true)) {
                            const auto& row = relData.rows[ri];
                            if (!row.deleted && row.srcTableID == boundID.tableID) {
                                pending.push_back(
                                    {relTableID, ri, nodeID_t{row.dstOffset, row.dstTableID}});
                            }
                        }
                    }
                    if (direction == ExtendDirection::BWD || direction == ExtendDirection::BOTH) {
                        for (auto ri : relData.adjacent(boundID.offset, false)) {
                            const auto& row = relData.rows[ri];
                            if (!row.deleted && row.dstTableID == boundID.tableID) {
                                pending.push_back(
                                    {relTableID, ri, nodeID_t{row.srcOffset, row.srcTableID}});
                            }
                        }
                    }
                }
            }
            sel_t outCount = 0;
            while (pendingPos < pending.size() && outCount < DEFAULT_VECTOR_CAPACITY) {
                const auto& c = pending[pendingPos++];
                const auto& relData = snap.relTables.at(c.relTableID);
                const auto& row = relData.rows[c.rowIdx];
                outNbrIDVector->setValue<nodeID_t>(outCount, c.nbrID);
                for (size_t i = 0; i < propNames.size(); ++i) {
                    if (propIsInternalID[i]) {
                        outPropVectors[i]->setValue<internalID_t>(outCount,
                            internalID_t{row.offset, c.relTableID});
                    } else if (relData.entry->containsProperty(propNames[i])) {
                        // RelGroupCatalogEntry property 0 is internal _ID; user props start at 1.
                        auto propID = relData.entry->getPropertyID(propNames[i]);
                        writeValueToVector(*outPropVectors[i], outCount, row.props[propID - 1]);
                    } else {
                        outPropVectors[i]->setNull(outCount, true);
                    }
                }
                ++outCount;
            }
            if (outCount > 0) {
                outState->getSelVectorUnsafe().setSelSize(outCount);
                return true;
            }
        }
    }

    std::unique_ptr<PhysicalOperator> copy() override {
        return std::make_unique<MockExtendOperator>(db, relTableIDs, direction, inNodeIDPos,
            outNbrIDPos, propNames, propIsInternalID, propPositions, children[0]->copy(), id,
            printInfo->copy());
    }

private:
    AttachedDatabase* db;
    std::vector<table_id_t> relTableIDs;
    ExtendDirection direction;
    DataPos inNodeIDPos;
    DataPos outNbrIDPos;
    std::vector<std::string> propNames;
    std::vector<bool> propIsInternalID;
    std::vector<DataPos> propPositions;
    ValueVector* inNodeIDVector = nullptr;
    ValueVector* outNbrIDVector = nullptr;
    std::vector<ValueVector*> outPropVectors;
    struct Candidate {
        table_id_t relTableID;
        uint32_t rowIdx;
        nodeID_t nbrID;
    };
    std::vector<Candidate> pending;
    size_t pendingPos = 0;
};

struct MockNodeInsertSpec {
    table_id_t tableID;
    DataPos nodeIDPos;
    std::vector<DataPos> returnPositions;
    std::vector<std::unique_ptr<ExpressionEvaluator>> evaluators;

    MockNodeInsertSpec copy() const {
        MockNodeInsertSpec out;
        out.tableID = tableID;
        out.nodeIDPos = nodeIDPos;
        out.returnPositions = returnPositions;
        for (const auto& e : evaluators) {
            out.evaluators.push_back(e->copy());
        }
        return out;
    }
};

struct MockRelInsertSpec {
    table_id_t relTableID;
    DataPos srcNodeIDPos;
    DataPos dstNodeIDPos;
    DataPos relIDPos;
    std::vector<DataPos> returnPositions;
    std::vector<std::unique_ptr<ExpressionEvaluator>> evaluators; // aligns with LogicalInsertInfo

    MockRelInsertSpec copy() const {
        MockRelInsertSpec out;
        out.relTableID = relTableID;
        out.srcNodeIDPos = srcNodeIDPos;
        out.dstNodeIDPos = dstNodeIDPos;
        out.relIDPos = relIDPos;
        out.returnPositions = returnPositions;
        for (const auto& e : evaluators) {
            out.evaluators.push_back(e->copy());
        }
        return out;
    }
};

static nodeID_t executeMockNodeInsert(MockSnapshot& snap, MockNodeInsertSpec& spec,
    ResultSet* resultSet) {
    auto& tableData = snap.nodeTables.at(spec.tableID);
    auto pkID = tableData.entry->getPrimaryKeyID();
    MockNodeRow row;
    row.offset = tableData.rows.size();
    row.props.reserve(spec.evaluators.size());
    for (auto& eval : spec.evaluators) {
        row.props.push_back(evaluateSingleValue(*eval));
    }
    auto pkKey = valueKey(row.props[pkID]);
    if (tableData.pkToOffset.contains(pkKey)) {
        throw RuntimeException(std::format("Duplicate primary key '{}' in table '{}'.", pkKey,
            tableData.entry->getName()));
    }
    tableData.pkToOffset.emplace(std::move(pkKey), row.offset);
    nodeID_t nodeID{row.offset, spec.tableID};
    if (spec.nodeIDPos.isValid()) {
        auto vec = resultSet->getValueVector(spec.nodeIDPos);
        auto pos = vec->state->getSelVector()[0];
        vec->setNull(pos, false);
        vec->setValue<nodeID_t>(pos, nodeID);
    }
    for (size_t i = 0; i < spec.returnPositions.size(); ++i) {
        if (spec.returnPositions[i].isValid()) {
            auto vec = resultSet->getValueVector(spec.returnPositions[i]);
            auto pos = vec->state->getSelVector()[0];
            writeValueToVector(*vec, pos, row.props[i]);
        }
    }
    tableData.rows.push_back(std::move(row));
    return nodeID;
}

static internalID_t executeMockRelInsert(MockSnapshot& snap, MockRelInsertSpec& spec,
    ResultSet* resultSet) {
    auto& relData = snap.relTables.at(spec.relTableID);
    auto srcVec = resultSet->getValueVector(spec.srcNodeIDPos);
    auto dstVec = resultSet->getValueVector(spec.dstNodeIDPos);
    auto srcID = srcVec->getValue<nodeID_t>(srcVec->state->getSelVector()[0]);
    auto dstID = dstVec->getValue<nodeID_t>(dstVec->state->getSelVector()[0]);
    MockRelRow row;
    row.offset = relData.rows.size();
    row.srcOffset = srcID.offset;
    row.dstOffset = dstID.offset;
    row.srcTableID = srcID.tableID;
    row.dstTableID = dstID.tableID;
    // Evaluators[0] corresponds to internal _ID (skip), evaluators[1..] are user properties.
    for (size_t i = 1; i < spec.evaluators.size(); ++i) {
        row.props.push_back(evaluateSingleValue(*spec.evaluators[i]));
    }
    internalID_t relID{row.offset, spec.relTableID};
    if (spec.relIDPos.isValid()) {
        auto vec = resultSet->getValueVector(spec.relIDPos);
        auto pos = vec->state->getSelVector()[0];
        vec->setNull(pos, false);
        vec->setValue<internalID_t>(pos, relID);
    }
    for (size_t i = 1; i < spec.returnPositions.size(); ++i) {
        if (spec.returnPositions[i].isValid()) {
            auto vec = resultSet->getValueVector(spec.returnPositions[i]);
            auto pos = vec->state->getSelVector()[0];
            writeValueToVector(*vec, pos, row.props[i - 1]);
        }
    }
    relData.rows.push_back(std::move(row));
    return relID;
}

class MockInsertOperator final : public PhysicalOperator {
public:
    MockInsertOperator(AttachedDatabase* db, std::vector<MockNodeInsertSpec> nodeSpecs,
        std::vector<MockRelInsertSpec> relSpecs, std::unique_ptr<PhysicalOperator> child,
        physical_op_id id, std::unique_ptr<OPPrintInfo> printInfo)
        : PhysicalOperator{PhysicalOperatorType::INSERT, std::move(child), id,
              std::move(printInfo)},
          db{db}, nodeSpecs{std::move(nodeSpecs)}, relSpecs{std::move(relSpecs)} {}

    bool isParallel() const override { return false; }

    void initLocalStateInternal(ResultSet* resultSet_, ExecutionContext* context) override {
        this->resultSet = resultSet_;
        for (auto& spec : nodeSpecs) {
            for (auto& eval : spec.evaluators) {
                eval->init(*resultSet_, context->clientContext);
            }
        }
        for (auto& spec : relSpecs) {
            for (auto& eval : spec.evaluators) {
                eval->init(*resultSet_, context->clientContext);
            }
        }
    }

    bool getNextTuplesInternal(ExecutionContext* context) override {
        if (!children[0]->getNextTuple(context)) {
            return false;
        }
        auto& tx =
            transaction::TransactionContext::Get(*context->clientContext)->getOrBeginAttachedTransaction(*db).cast<MockStorageTransaction>();
        auto& snap = tx.getMutableSnapshot();
        for (auto& spec : nodeSpecs) {
            executeMockNodeInsert(snap, spec, resultSet);
        }
        for (auto& spec : relSpecs) {
            executeMockRelInsert(snap, spec, resultSet);
        }
        return true;
    }

    std::unique_ptr<PhysicalOperator> copy() override {
        std::vector<MockNodeInsertSpec> nc;
        for (const auto& s : nodeSpecs) {
            nc.push_back(s.copy());
        }
        std::vector<MockRelInsertSpec> rc;
        for (const auto& s : relSpecs) {
            rc.push_back(s.copy());
        }
        return std::make_unique<MockInsertOperator>(db, std::move(nc), std::move(rc),
            children[0]->copy(), id, printInfo->copy());
    }

private:
    AttachedDatabase* db;
    std::vector<MockNodeInsertSpec> nodeSpecs;
    std::vector<MockRelInsertSpec> relSpecs;
};

struct MockSetSpec {
    TableType tableType;
    DataPos idPos;
    DataPos propVecPos;
    std::string propName;
    std::unique_ptr<ExpressionEvaluator> evaluator;

    MockSetSpec copy() const { return {tableType, idPos, propVecPos, propName, evaluator->copy()}; }
};

static void executeMockSet(MockSnapshot& snap, MockSetSpec& spec, ResultSet* resultSet) {
    auto idVec = resultSet->getValueVector(spec.idPos);
    auto idPos = idVec->state->getSelVector()[0];
    if (idVec->isNull(idPos)) {
        return;
    }
    auto val = evaluateSingleValue(*spec.evaluator);
    if (spec.tableType == TableType::NODE) {
        auto nodeID = idVec->getValue<nodeID_t>(idPos);
        auto& tableData = snap.nodeTables.at(nodeID.tableID);
        auto propID = tableData.entry->getPropertyID(spec.propName);
        tableData.rows[nodeID.offset].props[propID].copyValueFrom(val);
    } else {
        auto relID = idVec->getValue<internalID_t>(idPos);
        auto& relData = snap.relTables.at(relID.tableID);
        auto propID = relData.entry->getPropertyID(spec.propName);
        relData.rows[relID.offset].props[propID - 1].copyValueFrom(val);
    }
    if (spec.propVecPos.isValid()) {
        auto vec = resultSet->getValueVector(spec.propVecPos);
        auto pos = vec->state->getSelVector()[0];
        writeValueToVector(*vec, pos, val);
    }
}

class MockSetPropertyOperator final : public PhysicalOperator {
public:
    MockSetPropertyOperator(AttachedDatabase* db, std::vector<MockSetSpec> specs,
        std::unique_ptr<PhysicalOperator> child, physical_op_id id,
        std::unique_ptr<OPPrintInfo> printInfo)
        : PhysicalOperator{PhysicalOperatorType::SET_PROPERTY, std::move(child), id,
              std::move(printInfo)},
          db{db}, specs{std::move(specs)} {}

    bool isParallel() const override { return false; }

    void initLocalStateInternal(ResultSet* resultSet_, ExecutionContext* context) override {
        this->resultSet = resultSet_;
        for (auto& spec : specs) {
            spec.evaluator->init(*resultSet_, context->clientContext);
        }
    }

    bool getNextTuplesInternal(ExecutionContext* context) override {
        if (!children[0]->getNextTuple(context)) {
            return false;
        }
        auto& tx =
            transaction::TransactionContext::Get(*context->clientContext)->getOrBeginAttachedTransaction(*db).cast<MockStorageTransaction>();
        auto& snap = tx.getMutableSnapshot();
        for (auto& spec : specs) {
            executeMockSet(snap, spec, resultSet);
        }
        return true;
    }

    std::unique_ptr<PhysicalOperator> copy() override {
        std::vector<MockSetSpec> copied;
        for (const auto& s : specs) {
            copied.push_back(s.copy());
        }
        return std::make_unique<MockSetPropertyOperator>(db, std::move(copied), children[0]->copy(),
            id, printInfo->copy());
    }

private:
    AttachedDatabase* db;
    std::vector<MockSetSpec> specs;
};

struct MockDeleteSpec {
    TableType tableType;
    DeleteNodeType deleteType;
    DataPos idPos;
};

class MockDeleteOperator final : public PhysicalOperator {
public:
    MockDeleteOperator(AttachedDatabase* db, std::vector<MockDeleteSpec> specs,
        std::unique_ptr<PhysicalOperator> child, physical_op_id id,
        std::unique_ptr<OPPrintInfo> printInfo)
        : PhysicalOperator{PhysicalOperatorType::DELETE_, std::move(child), id,
              std::move(printInfo)},
          db{db}, specs{std::move(specs)} {}

    bool isParallel() const override { return false; }

    void initLocalStateInternal(ResultSet* resultSet_, ExecutionContext* /*context*/) override {
        this->resultSet = resultSet_;
    }

    bool getNextTuplesInternal(ExecutionContext* context) override {
        if (!children[0]->getNextTuple(context)) {
            return false;
        }
        auto& tx =
            transaction::TransactionContext::Get(*context->clientContext)->getOrBeginAttachedTransaction(*db).cast<MockStorageTransaction>();
        auto& snap = tx.getMutableSnapshot();
        for (const auto& spec : specs) {
            auto idVec = resultSet->getValueVector(spec.idPos);
            auto pos = idVec->state->getSelVector()[0];
            if (idVec->isNull(pos)) {
                continue;
            }
            if (spec.tableType == TableType::NODE) {
                auto nodeID = idVec->getValue<nodeID_t>(pos);
                auto& tableData = snap.nodeTables.at(nodeID.tableID);
                auto& row = tableData.rows[nodeID.offset];
                if (row.deleted) {
                    continue;
                }
                for (auto& [_, relData] : snap.relTables) {
                    for (auto& relRow : relData.rows) {
                        if (relRow.deleted) {
                            continue;
                        }
                        const bool touches = (relRow.srcTableID == nodeID.tableID &&
                                                 relRow.srcOffset == nodeID.offset) ||
                                             (relRow.dstTableID == nodeID.tableID &&
                                                 relRow.dstOffset == nodeID.offset);
                        if (touches) {
                            if (spec.deleteType == DeleteNodeType::DETACH_DELETE) {
                                relRow.deleted = true;
                            } else {
                                throw RuntimeException(std::format(
                                    "Cannot delete node with offset {} because it still has "
                                    "connected relationships. Use DETACH DELETE.",
                                    nodeID.offset));
                            }
                        }
                    }
                }
                auto pkID = tableData.entry->getPrimaryKeyID();
                tableData.pkToOffset.erase(valueKey(row.props[pkID]));
                row.deleted = true;
            } else {
                auto relID = idVec->getValue<internalID_t>(pos);
                snap.relTables.at(relID.tableID).rows[relID.offset].deleted = true;
            }
        }
        return true;
    }

    std::unique_ptr<PhysicalOperator> copy() override {
        return std::make_unique<MockDeleteOperator>(db, specs, children[0]->copy(), id,
            printInfo->copy());
    }

private:
    AttachedDatabase* db;
    std::vector<MockDeleteSpec> specs;
};

class MockMergeOperator final : public PhysicalOperator {
public:
    MockMergeOperator(AttachedDatabase* db, DataPos existenceMarkPos,
        std::vector<MockNodeInsertSpec> nodeInserts, std::vector<MockRelInsertSpec> relInserts,
        std::vector<MockSetSpec> onCreateSets, std::vector<MockSetSpec> onMatchSets,
        std::unique_ptr<PhysicalOperator> child, physical_op_id id,
        std::unique_ptr<OPPrintInfo> printInfo)
        : PhysicalOperator{PhysicalOperatorType::MERGE, std::move(child), id, std::move(printInfo)},
          db{db}, existenceMarkPos{existenceMarkPos}, nodeInserts{std::move(nodeInserts)},
          relInserts{std::move(relInserts)}, onCreateSets{std::move(onCreateSets)},
          onMatchSets{std::move(onMatchSets)} {}

    bool isParallel() const override { return false; }

    void initLocalStateInternal(ResultSet* resultSet_, ExecutionContext* context) override {
        this->resultSet = resultSet_;
        existenceMarkVec = resultSet_->getValueVector(existenceMarkPos).get();
        for (auto& spec : nodeInserts) {
            for (auto& e : spec.evaluators) {
                e->init(*resultSet_, context->clientContext);
            }
        }
        for (auto& spec : relInserts) {
            for (auto& e : spec.evaluators) {
                e->init(*resultSet_, context->clientContext);
            }
        }
        for (auto& spec : onCreateSets) {
            spec.evaluator->init(*resultSet_, context->clientContext);
        }
        for (auto& spec : onMatchSets) {
            spec.evaluator->init(*resultSet_, context->clientContext);
        }
    }

    bool getNextTuplesInternal(ExecutionContext* context) override {
        if (!children[0]->getNextTuple(context)) {
            return false;
        }
        auto& tx =
            transaction::TransactionContext::Get(*context->clientContext)->getOrBeginAttachedTransaction(*db).cast<MockStorageTransaction>();
        auto& snap = tx.getMutableSnapshot();
        auto markPos = existenceMarkVec->state->getSelVector()[0];
        bool exists =
            !existenceMarkVec->isNull(markPos) && existenceMarkVec->getValue<bool>(markPos);
        if (!exists) {
            for (auto& spec : nodeInserts) {
                executeMockNodeInsert(snap, spec, resultSet);
            }
            for (auto& spec : relInserts) {
                executeMockRelInsert(snap, spec, resultSet);
            }
            for (auto& spec : onCreateSets) {
                executeMockSet(snap, spec, resultSet);
            }
        } else {
            for (auto& spec : onMatchSets) {
                executeMockSet(snap, spec, resultSet);
            }
        }
        return true;
    }

    std::unique_ptr<PhysicalOperator> copy() override {
        std::vector<MockNodeInsertSpec> nc;
        for (const auto& s : nodeInserts) {
            nc.push_back(s.copy());
        }
        std::vector<MockRelInsertSpec> rc;
        for (const auto& s : relInserts) {
            rc.push_back(s.copy());
        }
        std::vector<MockSetSpec> oc;
        for (const auto& s : onCreateSets) {
            oc.push_back(s.copy());
        }
        std::vector<MockSetSpec> om;
        for (const auto& s : onMatchSets) {
            om.push_back(s.copy());
        }
        return std::make_unique<MockMergeOperator>(db, existenceMarkPos, std::move(nc),
            std::move(rc), std::move(oc), std::move(om), children[0]->copy(), id,
            printInfo->copy());
    }

private:
    AttachedDatabase* db;
    DataPos existenceMarkPos;
    ValueVector* existenceMarkVec = nullptr;
    std::vector<MockNodeInsertSpec> nodeInserts;
    std::vector<MockRelInsertSpec> relInserts;
    std::vector<MockSetSpec> onCreateSets;
    std::vector<MockSetSpec> onMatchSets;
};

class MockCopyFromSink final : public Sink {
public:
    MockCopyFromSink(AttachedDatabase* db, std::string tableName, TableType tableType,
        std::string fromTableName, std::string toTableName,
        std::vector<std::unique_ptr<ExpressionEvaluator>> evaluators,
        std::shared_ptr<FactorizedTable> fTable, std::unique_ptr<PhysicalOperator> child,
        physical_op_id id, std::unique_ptr<OPPrintInfo> printInfo)
        : Sink{PhysicalOperatorType::BATCH_INSERT, std::move(child), id, std::move(printInfo)},
          db{db}, tableName{std::move(tableName)}, tableType{tableType},
          fromTableName{std::move(fromTableName)}, toTableName{std::move(toTableName)},
          evaluators{std::move(evaluators)}, fTable{std::move(fTable)} {}

    bool isParallel() const override { return false; }

    void initLocalStateInternal(ResultSet* resultSet_, ExecutionContext* context) override {
        this->resultSet = resultSet_;
        for (auto& eval : evaluators) {
            eval->init(*resultSet_, context->clientContext);
        }
    }

    void executeInternal(ExecutionContext* context) override {
        auto& tx =
            transaction::TransactionContext::Get(*context->clientContext)->getOrBeginAttachedTransaction(*db).cast<MockStorageTransaction>();
        auto& snap = tx.getMutableSnapshot();
        uint64_t numCopied = 0;
        while (children[0]->getNextTuple(context)) {
            for (auto& eval : evaluators) {
                eval->evaluate();
            }
            // Determine number of rows in the current chunk from the first unflat evaluator.
            sel_t numRows = 1;
            const SelectionVector* selVec = nullptr;
            for (auto& eval : evaluators) {
                if (!eval->resultVector->state->isFlat()) {
                    selVec = &eval->resultVector->state->getSelVector();
                    numRows = selVec->getSelSize();
                    break;
                }
            }
            for (sel_t i = 0; i < numRows; ++i) {
                sel_t pos = selVec ? (*selVec)[i] : 0;
                if (tableType == TableType::NODE) {
                    auto* entry = snap.findTableByName(tableName);
                    auto& tableData = snap.nodeTables.at(entry->getTableID());
                    auto pkID = tableData.entry->getPrimaryKeyID();
                    MockNodeRow row;
                    row.offset = tableData.rows.size();
                    for (auto& eval : evaluators) {
                        row.props.push_back(evaluateValueAt(*eval, pos));
                    }
                    auto pkKey = valueKey(row.props[pkID]);
                    if (tableData.pkToOffset.contains(pkKey)) {
                        throw RuntimeException(std::format(
                            "Duplicate primary key '{}' in table '{}'.", pkKey, tableName));
                    }
                    tableData.pkToOffset.emplace(std::move(pkKey), row.offset);
                    tableData.rows.push_back(std::move(row));
                    ++numCopied;
                } else {
                    auto* relEntry = snap.findTableByName(tableName);
                    auto* fromEntry = snap.findTableByName(fromTableName);
                    auto* toEntry = snap.findTableByName(toTableName);
                    auto& relData = snap.relTables.at(relEntry->getTableID());
                    auto& fromData = snap.nodeTables.at(fromEntry->getTableID());
                    auto& toData = snap.nodeTables.at(toEntry->getTableID());
                    auto srcKey = valueKey(evaluateValueAt(*evaluators[0], pos));
                    auto dstKey = valueKey(evaluateValueAt(*evaluators[1], pos));
                    if (!fromData.pkToOffset.contains(srcKey) ||
                        !toData.pkToOffset.contains(dstKey)) {
                        throw RuntimeException(
                            std::format("Cannot find endpoint key '{}' or '{}' during COPY FROM.",
                                srcKey, dstKey));
                    }
                    MockRelRow row;
                    row.offset = relData.rows.size();
                    row.srcTableID = fromEntry->getTableID();
                    row.dstTableID = toEntry->getTableID();
                    row.srcOffset = fromData.pkToOffset.at(srcKey);
                    row.dstOffset = toData.pkToOffset.at(dstKey);
                    for (size_t c = 2; c < evaluators.size(); ++c) {
                        row.props.push_back(evaluateValueAt(*evaluators[c], pos));
                    }
                    relData.rows.push_back(std::move(row));
                    ++numCopied;
                }
            }
        }
        auto* mm = MemoryManager::Get(*context->clientContext);
        auto msg = std::format("{} tuples have been copied to the {} table.", numCopied, tableName);
        if (tableType == TableType::NODE) {
            FactorizedTableUtils::appendNodeCopyResultToTable(fTable.get(), msg, 0, {}, mm);
        } else {
            FactorizedTableUtils::appendStringToTable(fTable.get(), msg, mm);
        }
    }

    std::shared_ptr<FactorizedTable> getResultFTable() const override { return fTable; }

    std::unique_ptr<QueryResult> getQueryResult() const override {
        return std::make_unique<MaterializedQueryResult>(fTable);
    }

    std::unique_ptr<PhysicalOperator> copy() override {
        std::vector<std::unique_ptr<ExpressionEvaluator>> copied;
        for (const auto& e : evaluators) {
            copied.push_back(e->copy());
        }
        return std::make_unique<MockCopyFromSink>(db, tableName, tableType, fromTableName,
            toTableName, std::move(copied), fTable, children[0]->copy(), id, printInfo->copy());
    }

private:
    AttachedDatabase* db;
    std::string tableName;
    TableType tableType;
    std::string fromTableName;
    std::string toTableName;
    std::vector<std::unique_ptr<ExpressionEvaluator>> evaluators;
    std::shared_ptr<FactorizedTable> fTable;
};

// ---------------------------------------------------------------------------
// Extension-owned Catalog subclass
// ---------------------------------------------------------------------------

class MockStorageCatalog final : public Catalog {
public:
    explicit MockStorageCatalog(std::shared_ptr<MockGraphStore> store) : store{std::move(store)} {}

    bool containsTable(const Transaction* transaction, const std::string& tableName,
        bool /*useInternal*/ = true) const override {
        return activeSnapshot(transaction).findTableByName(tableName) != nullptr;
    }

    bool containsTable(const Transaction* transaction, table_id_t tableID,
        bool /*useInternal*/ = true) const override {
        return activeSnapshot(transaction).findTableByID(tableID) != nullptr;
    }

    TableCatalogEntry* getTableCatalogEntry(const Transaction* transaction,
        const std::string& tableName, bool /*useInternal*/ = true) const override {
        auto* entry = activeSnapshot(transaction).findTableByName(tableName);
        if (!entry) {
            throw RuntimeException(std::format("Table '{}' does not exist.", tableName));
        }
        entry->setOwningCatalog(const_cast<MockStorageCatalog*>(this));
        return entry;
    }

    TableCatalogEntry* getTableCatalogEntry(const Transaction* transaction,
        table_id_t tableID) const override {
        auto* entry = activeSnapshot(transaction).findTableByID(tableID);
        if (!entry) {
            throw RuntimeException(std::format("Table ID {} does not exist.", tableID));
        }
        entry->setOwningCatalog(const_cast<MockStorageCatalog*>(this));
        return entry;
    }

    std::vector<NodeTableCatalogEntry*> getNodeTableEntries(const Transaction* transaction,
        bool /*useInternal*/ = true) const override {
        std::vector<NodeTableCatalogEntry*> result;
        const auto& snap = activeSnapshot(transaction);
        for (const auto& [_, t] : snap.nodeTables) {
            t.entry->setOwningCatalog(const_cast<MockStorageCatalog*>(this));
            result.push_back(t.entry.get());
        }
        return result;
    }

    std::vector<RelGroupCatalogEntry*> getRelGroupEntries(const Transaction* transaction,
        bool /*useInternal*/ = true) const override {
        std::vector<RelGroupCatalogEntry*> result;
        const auto& snap = activeSnapshot(transaction);
        for (const auto& [_, t] : snap.relTables) {
            t.entry->setOwningCatalog(const_cast<MockStorageCatalog*>(this));
            result.push_back(t.entry.get());
        }
        return result;
    }

    std::vector<TableCatalogEntry*> getTableEntries(const Transaction* transaction,
        bool /*useInternal*/ = true) const override {
        std::vector<TableCatalogEntry*> result;
        const auto& snap = activeSnapshot(transaction);
        for (const auto& [_, t] : snap.nodeTables) {
            t.entry->setOwningCatalog(const_cast<MockStorageCatalog*>(this));
            result.push_back(t.entry.get());
        }
        for (const auto& [_, t] : snap.relTables) {
            t.entry->setOwningCatalog(const_cast<MockStorageCatalog*>(this));
            result.push_back(t.entry.get());
        }
        return result;
    }

    CatalogEntry* createTable(ClientContext& /*context*/, StorageTransaction& transaction,
        const BoundCreateTableInfo& info) override {
        auto& snap = transaction.cast<MockStorageTransaction>().getMutableSnapshot();
        auto tid = snap.nextTableID++;
        if (info.type == CatalogEntryType::NODE_TABLE_ENTRY) {
            auto& extra = *info.extraInfo->constPtrCast<BoundExtraCreateNodeTableInfo>();
            auto entry =
                std::make_unique<NodeTableCatalogEntry>(info.tableName, extra.primaryKeyName);
            entry->setOID(tid);
            entry->setOwningCatalog(this);
            for (const auto& def : extra.propertyDefinitions) {
                entry->addProperty(def);
            }
            auto* raw = entry.get();
            MockNodeTableData data;
            data.entry = std::move(entry);
            snap.nodeTables.emplace(tid, std::move(data));
            return raw;
        } else if (info.type == CatalogEntryType::REL_GROUP_ENTRY) {
            auto& extra = *info.extraInfo->constPtrCast<BoundExtraCreateRelTableGroupInfo>();
            std::vector<RelTableCatalogInfo> relInfos;
            for (const auto& ri : extra.relTableInfos) {
                relInfos.emplace_back(ri.nodePair, tid, ri.srcMultiplicity, ri.dstMultiplicity);
            }
            auto entry =
                std::make_unique<RelGroupCatalogEntry>(info.tableName, extra.srcMultiplicity,
                    extra.dstMultiplicity, extra.storageDirection, std::move(relInfos));
            entry->setOID(tid);
            entry->setOwningCatalog(this);
            for (const auto& def : extra.propertyDefinitions) {
                entry->addProperty(def);
            }
            auto* raw = entry.get();
            MockRelTableData data;
            data.entry = std::move(entry);
            snap.relTables.emplace(tid, std::move(data));
            return raw;
        }
        throw RuntimeException("Unsupported table entry type.");
    }

    void dropTable(ClientContext& /*context*/, StorageTransaction& transaction,
        const DropInfo& dropInfo) override {
        // POC: GraphAr v2 has no "drop type" commit yet; fail instead of diverging silently.
        throw RuntimeException("DROP TABLE is not supported on GraphAr v2 datasets yet (POC).");
        auto& snap = transaction.cast<MockStorageTransaction>().getMutableSnapshot();
        auto* entry = snap.findTableByName(dropInfo.name);
        if (!entry) {
            throw RuntimeException(std::format("Table '{}' does not exist.", dropInfo.name));
        }
        auto tid = entry->getTableID();
        if (entry->getType() == CatalogEntryType::NODE_TABLE_ENTRY) {
            for (const auto& [_, relData] : snap.relTables) {
                if (relData.entry->isParent(tid)) {
                    throw RuntimeException(
                        std::format("Cannot drop node table '{}': referenced by rel table '{}'.",
                            dropInfo.name, relData.entry->getName()));
                }
            }
            snap.nodeTables.erase(tid);
        } else {
            snap.relTables.erase(tid);
        }
    }

    void alterTable(ClientContext& context, StorageTransaction& transaction,
        const BoundAlterInfo& alterInfo) override {
        // POC: no schema evolution commit yet (see v2-transactions.md, DDL).
        throw RuntimeException("ALTER TABLE is not supported on GraphAr v2 datasets yet (POC).");
        auto& snap = transaction.cast<MockStorageTransaction>().getMutableSnapshot();
        auto* entry = snap.findTableByName(alterInfo.tableName);
        if (!entry) {
            throw RuntimeException(std::format("Table '{}' does not exist.", alterInfo.tableName));
        }
        auto tid = entry->getTableID();
        switch (alterInfo.alterType) {
        case AlterType::ADD_PROPERTY: {
            auto& extra = alterInfo.extraInfo->constCast<BoundExtraAddPropertyInfo>();
            auto defaultVal = Value::createNullValue(extra.propertyDefinition.getType());
            if (extra.boundDefault != nullptr) {
                ExpressionMapper mapper;
                auto eval = mapper.getConstantEvaluator(extra.boundDefault);
                ResultSet emptyRS;
                eval->init(emptyRS, &context);
                defaultVal = evaluateSingleValue(*eval);
            }
            entry->addProperty(extra.propertyDefinition);
            if (entry->getType() == CatalogEntryType::NODE_TABLE_ENTRY) {
                for (auto& row : snap.nodeTables.at(tid).rows) {
                    row.props.push_back(defaultVal);
                }
            } else {
                for (auto& row : snap.relTables.at(tid).rows) {
                    row.props.push_back(defaultVal);
                }
            }
        } break;
        case AlterType::DROP_PROPERTY: {
            auto& extra = alterInfo.extraInfo->constCast<BoundExtraDropPropertyInfo>();
            auto propID = entry->getPropertyID(extra.propertyName);
            entry->dropProperty(extra.propertyName);
            if (entry->getType() == CatalogEntryType::NODE_TABLE_ENTRY) {
                for (auto& row : snap.nodeTables.at(tid).rows) {
                    row.props.erase(row.props.begin() + propID);
                }
            } else {
                for (auto& row : snap.relTables.at(tid).rows) {
                    row.props.erase(row.props.begin() + (propID - 1));
                }
            }
        } break;
        case AlterType::RENAME_PROPERTY: {
            auto& extra = alterInfo.extraInfo->constCast<BoundExtraRenamePropertyInfo>();
            entry->renameProperty(extra.oldName, extra.newName);
        } break;
        case AlterType::RENAME: {
            auto& extra = alterInfo.extraInfo->constCast<BoundExtraRenameTableInfo>();
            entry->rename(extra.newName);
        } break;
        case AlterType::COMMENT: {
            auto& extra = alterInfo.extraInfo->constCast<BoundExtraCommentInfo>();
            entry->setComment(extra.comment);
        } break;
        default:
            throw RuntimeException("Unsupported ALTER operation on mock storage extension.");
        }
    }

    std::unique_ptr<PhysicalOperator> planScanNodeTable(PlanMapper& mapper,
        const LogicalScanNodeTable& scan) override {
        const auto* outSchema = scan.getSchema();
        auto nodeIDPos = mapper.getDataPos(*scan.getNodeID(), *outSchema);
        std::vector<std::string> propNames;
        std::vector<DataPos> propPositions;
        for (const auto& expr : scan.getProperties()) {
            propNames.push_back(expr->constCast<PropertyExpression>().getPropertyName());
            propPositions.push_back(mapper.getDataPos(*expr, *outSchema));
        }
        return std::make_unique<MockNodeScanOperator>(getAttachedDatabase(), scan.getTableIDs(),
            nodeIDPos, std::move(propNames), std::move(propPositions), mapper.getOperatorID(),
            std::make_unique<OPPrintInfo>());
    }

    std::unique_ptr<PhysicalOperator> planExtend(PlanMapper& mapper, const LogicalExtend& extend,
        std::unique_ptr<PhysicalOperator> prevOperator) override {
        const auto* inSchema = extend.getChild(0)->getSchema();
        const auto* outSchema = extend.getSchema();
        auto inNodeIDPos = mapper.getDataPos(*extend.getBoundNode()->getInternalID(), *inSchema);
        auto outNbrIDPos = mapper.getDataPos(*extend.getNbrNode()->getInternalID(), *outSchema);
        std::vector<std::string> propNames;
        std::vector<bool> propIsInternalID;
        std::vector<DataPos> propPositions;
        for (const auto& expr : extend.getProperties()) {
            auto& prop = expr->constCast<PropertyExpression>();
            propNames.push_back(prop.getPropertyName());
            propIsInternalID.push_back(prop.isInternalID());
            propPositions.push_back(mapper.getDataPos(*expr, *outSchema));
        }
        return std::make_unique<MockExtendOperator>(getAttachedDatabase(),
            extend.getRel()->getTableIDs(), extend.getDirection(), inNodeIDPos, outNbrIDPos,
            std::move(propNames), std::move(propIsInternalID), std::move(propPositions),
            std::move(prevOperator), mapper.getOperatorID(), std::make_unique<OPPrintInfo>());
    }

    std::unique_ptr<PhysicalOperator> planInsert(PlanMapper& mapper, const LogicalInsert& insert,
        std::unique_ptr<PhysicalOperator> prevOperator) override {
        const auto* inSchema = insert.getChild(0)->getSchema();
        const auto* outSchema = insert.getSchema();
        std::vector<MockNodeInsertSpec> nodeSpecs;
        std::vector<MockRelInsertSpec> relSpecs;
        for (const auto& info : insert.getInfos()) {
            if (info.tableType == TableType::NODE) {
                nodeSpecs.push_back(buildNodeInsertSpec(mapper, info, *inSchema, *outSchema));
            } else {
                relSpecs.push_back(buildRelInsertSpec(mapper, info, *inSchema, *outSchema));
            }
        }
        return std::make_unique<MockInsertOperator>(getAttachedDatabase(), std::move(nodeSpecs),
            std::move(relSpecs), std::move(prevOperator), mapper.getOperatorID(),
            std::make_unique<OPPrintInfo>());
    }

    std::unique_ptr<PhysicalOperator> planSetProperty(PlanMapper& mapper,
        const LogicalSetProperty& setProperty,
        std::unique_ptr<PhysicalOperator> prevOperator) override {
        const auto* inSchema = setProperty.getChild(0)->getSchema();
        std::vector<MockSetSpec> specs;
        for (const auto& info : setProperty.getInfos()) {
            specs.push_back(buildSetSpec(mapper, info, *inSchema));
        }
        return std::make_unique<MockSetPropertyOperator>(getAttachedDatabase(), std::move(specs),
            std::move(prevOperator), mapper.getOperatorID(), std::make_unique<OPPrintInfo>());
    }

    std::unique_ptr<PhysicalOperator> planDelete(PlanMapper& mapper, const LogicalDelete& del,
        std::unique_ptr<PhysicalOperator> prevOperator) override {
        const auto* inSchema = del.getChild(0)->getSchema();
        std::vector<MockDeleteSpec> specs;
        for (const auto& info : del.getInfos()) {
            auto& pattern = info.pattern->constCast<NodeOrRelExpression>();
            specs.push_back(MockDeleteSpec{info.tableType, info.deleteType,
                mapper.getDataPos(*pattern.getInternalID(), *inSchema)});
        }
        return std::make_unique<MockDeleteOperator>(getAttachedDatabase(), std::move(specs),
            std::move(prevOperator), mapper.getOperatorID(), std::make_unique<OPPrintInfo>());
    }

    std::unique_ptr<PhysicalOperator> planMerge(PlanMapper& mapper, const LogicalMerge& merge,
        std::unique_ptr<PhysicalOperator> prevOperator) override {
        const auto* inSchema = merge.getChild(0)->getSchema();
        const auto* outSchema = merge.getSchema();
        auto existenceMarkPos = mapper.getDataPos(*merge.getExistenceMark(), *inSchema);
        std::vector<MockNodeInsertSpec> nodeInserts;
        for (const auto& info : merge.getInsertNodeInfos()) {
            nodeInserts.push_back(buildNodeInsertSpec(mapper, info, *inSchema, *outSchema));
        }
        std::vector<MockRelInsertSpec> relInserts;
        for (const auto& info : merge.getInsertRelInfos()) {
            relInserts.push_back(buildRelInsertSpec(mapper, info, *inSchema, *outSchema));
        }
        std::vector<MockSetSpec> onCreateSets;
        for (const auto& info : merge.getOnCreateSetNodeInfos()) {
            onCreateSets.push_back(buildSetSpec(mapper, info, *inSchema));
        }
        for (const auto& info : merge.getOnCreateSetRelInfos()) {
            onCreateSets.push_back(buildSetSpec(mapper, info, *inSchema));
        }
        std::vector<MockSetSpec> onMatchSets;
        for (const auto& info : merge.getOnMatchSetNodeInfos()) {
            onMatchSets.push_back(buildSetSpec(mapper, info, *inSchema));
        }
        for (const auto& info : merge.getOnMatchSetRelInfos()) {
            onMatchSets.push_back(buildSetSpec(mapper, info, *inSchema));
        }
        return std::make_unique<MockMergeOperator>(getAttachedDatabase(), existenceMarkPos,
            std::move(nodeInserts), std::move(relInserts), std::move(onCreateSets),
            std::move(onMatchSets), std::move(prevOperator), mapper.getOperatorID(),
            std::make_unique<OPPrintInfo>());
    }

    std::unique_ptr<PhysicalOperator> planCopyFrom(PlanMapper& mapper,
        const LogicalCopyFrom& copyFrom, std::unique_ptr<PhysicalOperator> prevOperator) override {
        const auto* info = copyFrom.getInfo();
        const auto* schema = copyFrom.getSchema();
        auto* mm = MemoryManager::Get(*mapper.getClientContext());
        auto fTable = info->tableType == TableType::NODE ?
                          FactorizedTableUtils::getNodeCopyResultFTable(mm) :
                          FactorizedTableUtils::getSingleStringColumnFTable(mm);
        ExpressionMapper exprMapper(schema);
        std::vector<std::unique_ptr<ExpressionEvaluator>> evaluators;
        for (const auto& expr : info->columnExprs) {
            evaluators.push_back(exprMapper.getEvaluator(expr));
        }
        std::string fromTable, toTable;
        if (info->tableType == TableType::REL) {
            auto& extra = info->extraInfo->constCast<ExtraBoundCopyRelInfo>();
            fromTable = extra.fromTableName;
            toTable = extra.toTableName;
        }
        auto sink = std::make_unique<MockCopyFromSink>(getAttachedDatabase(), info->tableName,
            info->tableType, std::move(fromTable), std::move(toTable), std::move(evaluators),
            std::move(fTable), std::move(prevOperator), mapper.getOperatorID(),
            std::make_unique<OPPrintInfo>());
        sink->setDescriptor(std::make_unique<ResultSetDescriptor>(copyFrom.getSchema()));
        return sink;
    }

private:
    const MockSnapshot& activeSnapshot(const Transaction* transaction) const {
        if (auto* stx = tryGetStorageTransaction(transaction)) {
            return stx->cast<MockStorageTransaction>().getActiveSnapshot();
        }
        // Fallback for non-transactional metadata inspection (e.g. DUMMY_TRANSACTION).
        fallbackSnap = store->pinSnapshot();
        return *fallbackSnap;
    }

    static MockNodeInsertSpec buildNodeInsertSpec(PlanMapper& mapper, const LogicalInsertInfo& info,
        const Schema& inSchema, const Schema& outSchema) {
        auto& node = info.pattern->constCast<NodeExpression>();
        MockNodeInsertSpec spec;
        spec.tableID = node.getEntry(0)->getTableID();
        spec.nodeIDPos = outSchema.isExpressionInScope(*node.getInternalID()) ?
                             mapper.getDataPos(*node.getInternalID(), outSchema) :
                             DataPos::getInvalidPos();
        for (size_t i = 0; i < info.columnDataExprs.size(); ++i) {
            if (info.isReturnColumnExprs[i]) {
                spec.returnPositions.push_back(mapper.getDataPos(*info.columnExprs[i], outSchema));
            } else {
                spec.returnPositions.push_back(DataPos::getInvalidPos());
            }
        }
        ExpressionMapper exprMapper(&inSchema);
        for (const auto& expr : info.columnDataExprs) {
            spec.evaluators.push_back(exprMapper.getEvaluator(expr));
        }
        return spec;
    }

    static MockRelInsertSpec buildRelInsertSpec(PlanMapper& mapper, const LogicalInsertInfo& info,
        const Schema& inSchema, const Schema& outSchema) {
        auto& rel = info.pattern->constCast<RelExpression>();
        MockRelInsertSpec spec;
        spec.relTableID = rel.getEntry(0)->getTableID();
        spec.srcNodeIDPos = mapper.getDataPos(*rel.getSrcNode()->getInternalID(), inSchema);
        spec.dstNodeIDPos = mapper.getDataPos(*rel.getDstNode()->getInternalID(), inSchema);
        if (outSchema.isExpressionInScope(*rel.getInternalID())) {
            spec.relIDPos = mapper.getDataPos(*rel.getInternalID(), outSchema);
        } else if (inSchema.isExpressionInScope(*rel.getInternalID())) {
            spec.relIDPos = mapper.getDataPos(*rel.getInternalID(), inSchema);
        } else {
            spec.relIDPos = DataPos::getInvalidPos();
        }
        for (size_t i = 0; i < info.columnDataExprs.size(); ++i) {
            if (info.isReturnColumnExprs[i]) {
                spec.returnPositions.push_back(mapper.getDataPos(*info.columnExprs[i], outSchema));
            } else {
                spec.returnPositions.push_back(DataPos::getInvalidPos());
            }
        }
        ExpressionMapper exprMapper(&outSchema);
        for (const auto& expr : info.columnDataExprs) {
            spec.evaluators.push_back(exprMapper.getEvaluator(expr));
        }
        return spec;
    }

    static MockSetSpec buildSetSpec(PlanMapper& mapper, const BoundSetPropertyInfo& info,
        const Schema& schema) {
        auto& pattern = info.pattern->constCast<NodeOrRelExpression>();
        auto& prop = info.column->constCast<PropertyExpression>();
        auto idPos = mapper.getDataPos(*pattern.getInternalID(), schema);
        auto propPos = schema.isExpressionInScope(prop) ? mapper.getDataPos(prop, schema) :
                                                          DataPos::getInvalidPos();
        ExpressionMapper exprMapper(&schema);
        return MockSetSpec{info.tableType, idPos, propPos, prop.getPropertyName(),
            exprMapper.getEvaluator(info.columnData)};
    }

    std::shared_ptr<MockGraphStore> store;
    mutable std::shared_ptr<const MockSnapshot> fallbackSnap;
};

} // namespace

class GraphArV2StorageExtension final : public StorageExtension {
public:
    explicit GraphArV2StorageExtension(std::shared_ptr<MockExtensionInfo> info)
        : StorageExtension{attachCatalog, createTxnManager, std::move(info)} {}

    bool canHandleDB(std::string dbType) const override {
        return StringUtils::caseInsensitiveEquals(dbType, "graphar");
    }

    static std::unique_ptr<Catalog> attachCatalog(StorageExtensionInfo* storageInfo,
        ClientContext& /*context*/, AttachedDatabase& db, const std::string& /*dbName*/,
        const std::string& dbPath, const AttachOption& /*options*/) {
        auto* info = dynamic_cast<MockExtensionInfo*>(storageInfo);
        std::shared_ptr<MockGraphStore> store;
        try {
            store = info->getOrCreateStore(dbPath);
        } catch (const std::exception& e) {
            throw RuntimeException(std::string("Cannot attach GraphAr dataset: ") + e.what());
        }
        std::lock_guard lck{attachMtx};
        dbToStore[&db] = store;
        return std::make_unique<MockStorageCatalog>(std::move(store));
    }

    static std::unique_ptr<StorageTransactionManager> createTxnManager(
        StorageExtensionInfo* /*storageInfo*/, AttachedDatabase& db, Catalog& catalog) {
        std::shared_ptr<MockGraphStore> store;
        {
            std::lock_guard lck{attachMtx};
            store = dbToStore.at(&db);
            dbToStore.erase(&db);
        }
        return std::make_unique<MockStorageTransactionManager>(db, catalog, std::move(store));
    }

    inline static std::mutex attachMtx;
    inline static std::unordered_map<AttachedDatabase*, std::shared_ptr<MockGraphStore>> dbToStore;
};

void registerGraphArV2Storage(main::ClientContext* context) {
    context->getDatabase()->registerStorageExtension("graphar",
        std::make_unique<GraphArV2StorageExtension>(std::make_shared<MockExtensionInfo>()));
}

} // namespace graphar_extension
} // namespace lbug
