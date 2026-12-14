#include <filesystem>
#include <fstream>
#include <mutex>
#include <numeric>

#include "arrow/api.h"
#include "arrow/compute/api.h"
#include "arrow/compute/initialize.h"
#include "binder/binder.h"
#include "catalog/catalog.h"
#include "catalog/catalog_entry/node_table_catalog_entry.h"
#include "catalog/catalog_entry/rel_group_catalog_entry.h"
#include "common/types/date_t.h"
#include "common/types/timestamp_t.h"
#include "common/types/value/nested.h"
#include "common/vector/value_vector.h"
#include "function/export/export_function.h"
#include "function/table/bind_data.h"
#include "function/table/bind_input.h"
#include "function/table/simple_table_function.h"
#include "function/table/table_function.h"
#include "graphar/arrow/chunk_writer.h"
#include "graphar/graph_info.h"
#include "graphar/types.h"
#include "graphar/version_parser.h"
#include "graphar_functions.h"
#include "graphar_utils.h"
#include "main/client_context.h"
#include "processor/execution_context.h"
#include "storage/storage_manager.h"
#include "storage/table/table.h"
#include "transaction/transaction.h"
#include <format>

using namespace lbug::common;
using namespace lbug::function;

namespace lbug {
namespace graphar_extension {

namespace {

constexpr int64_t DEFAULT_VERTEX_CHUNK_SIZE = 16384;
constexpr int64_t DEFAULT_EDGE_CHUNK_SIZE = 65536;

std::string vertexYamlName(const std::string& type) {
    return type + ".vertex.yml";
}

std::string edgeTriple(const std::string& src, const std::string& edge, const std::string& dst) {
    return src + "_" + edge + "_" + dst;
}

std::string edgeYamlName(const std::string& triple) {
    return triple + ".edge.yml";
}

void checkArrow(const arrow::Status& status, const std::string& what) {
    if (!status.ok()) {
        throw RuntimeException("Arrow error while " + what + ": " + status.ToString());
    }
}

template<typename T>
T unwrapArrow(arrow::Result<T>&& result, const std::string& what) {
    checkArrow(result.status(), what);
    return std::move(result).ValueUnsafe();
}

std::shared_ptr<const graphar::InfoVersion> infoVersion() {
    static auto version =
        GraphArUtils::unwrap(graphar::InfoVersion::Parse("gar/v1"), "parsing info version");
    return version;
}

void ensureArrowCompute() {
    static std::once_flag flag;
    std::call_once(flag, [] { checkArrow(arrow::compute::Initialize(), "initializing compute"); });
}

// ---------------------------------------------------------------------------------------------
// COPY (...) TO '<dir>/<name>.gar' (...)
//
// Vertex mode (option `type`, no `src`/`dst`): the query returns `_graphArVertexIndex` plus the
// properties. Edge mode (options `src`, `type`, `dst`): the query returns `_graphArSrcIndex`,
// `_graphArDstIndex` plus the properties. All rows are collected, sorted and written with the
// GraphAr chunk writers as parquet; edges are written both ordered_by_source (CSR) and
// ordered_by_dest (CSC). The type's YAML is written next to the data, `<dir>/<type>.vertex.yml`
// or `<dir>/<src>_<edge>_<dst>.edge.yml`.
// ---------------------------------------------------------------------------------------------

struct GarCopyBindData final : ExportFuncBindData {
    std::string type;
    std::string srcType;
    std::string dstType;
    std::string primaryKey;
    int64_t chunkSize = 0;
    int64_t srcChunkSize = DEFAULT_VERTEX_CHUNK_SIZE;
    int64_t dstChunkSize = DEFAULT_VERTEX_CHUNK_SIZE;
    int64_t srcCount = -1;
    int64_t dstCount = -1;

    GarCopyBindData(std::vector<std::string> columnNames, std::string fileName)
        : ExportFuncBindData{std::move(columnNames), std::move(fileName)} {}

    bool isEdge() const { return !srcType.empty(); }

    std::unique_ptr<ExportFuncBindData> copy() const override {
        auto result = std::make_unique<GarCopyBindData>(columnNames, fileName);
        result->setDataType(LogicalType::copy(types));
        result->type = type;
        result->srcType = srcType;
        result->dstType = dstType;
        result->primaryKey = primaryKey;
        result->chunkSize = chunkSize;
        result->srcChunkSize = srcChunkSize;
        result->dstChunkSize = dstChunkSize;
        result->srcCount = srcCount;
        result->dstCount = dstCount;
        return result;
    }
};

void appendValue(arrow::ArrayBuilder& builder, const ValueVector& vector, sel_t pos) {
    if (vector.isNull(pos)) {
        checkArrow(builder.AppendNull(), "appending null");
        return;
    }
    arrow::Status status;
    switch (vector.dataType.getLogicalTypeID()) {
    case LogicalTypeID::BOOL:
        status = static_cast<arrow::BooleanBuilder&>(builder).Append(vector.getValue<bool>(pos));
        break;
    case LogicalTypeID::INT8:
        status = static_cast<arrow::Int32Builder&>(builder).Append(vector.getValue<int8_t>(pos));
        break;
    case LogicalTypeID::INT16:
        status = static_cast<arrow::Int32Builder&>(builder).Append(vector.getValue<int16_t>(pos));
        break;
    case LogicalTypeID::INT32:
        status = static_cast<arrow::Int32Builder&>(builder).Append(vector.getValue<int32_t>(pos));
        break;
    case LogicalTypeID::UINT8:
        status = static_cast<arrow::Int32Builder&>(builder).Append(vector.getValue<uint8_t>(pos));
        break;
    case LogicalTypeID::UINT16:
        status = static_cast<arrow::Int32Builder&>(builder).Append(vector.getValue<uint16_t>(pos));
        break;
    case LogicalTypeID::INT64:
    case LogicalTypeID::SERIAL:
        status = static_cast<arrow::Int64Builder&>(builder).Append(vector.getValue<int64_t>(pos));
        break;
    case LogicalTypeID::UINT32:
        status = static_cast<arrow::Int64Builder&>(builder).Append(vector.getValue<uint32_t>(pos));
        break;
    case LogicalTypeID::FLOAT:
        status = static_cast<arrow::FloatBuilder&>(builder).Append(vector.getValue<float>(pos));
        break;
    case LogicalTypeID::DOUBLE:
        status = static_cast<arrow::DoubleBuilder&>(builder).Append(vector.getValue<double>(pos));
        break;
    case LogicalTypeID::STRING: {
        auto& str = vector.getValue<string_t>(pos);
        status = static_cast<arrow::LargeStringBuilder&>(builder).Append(
            reinterpret_cast<const char*>(str.getData()), str.len);
    } break;
    case LogicalTypeID::DATE:
        status =
            static_cast<arrow::Date32Builder&>(builder).Append(vector.getValue<date_t>(pos).days);
        break;
    case LogicalTypeID::TIMESTAMP_MS:
        status = static_cast<arrow::TimestampBuilder&>(builder).Append(
            vector.getValue<timestamp_ms_t>(pos).value);
        break;
    default:
        throw RuntimeException(
            "Cannot export a column of type " + vector.dataType.toString() + " to GraphAr");
    }
    checkArrow(status, "appending value");
}

struct GarCopyLocalState final : ExportFuncLocalState {
    std::vector<std::unique_ptr<arrow::ArrayBuilder>> builders;
};

struct GarCopySharedState final : ExportFuncSharedState {
    std::mutex mtx;
    std::string dir;
    std::vector<std::shared_ptr<arrow::Field>> fields;
    std::vector<arrow::ArrayVector> chunks; // per column

    void init(main::ClientContext& context, const ExportFuncBindData& bindData) override {
        const auto path = GraphArUtils::resolvePath(&context, bindData.fileName);
        dir = std::filesystem::path{path}.parent_path().string();
        std::filesystem::create_directories(dir);
        fields.clear();
        for (auto i = 0u; i < bindData.columnNames.size(); ++i) {
            fields.push_back(arrow::field(bindData.columnNames[i],
                GraphArUtils::toArrowType(bindData.types[i])));
        }
        chunks.assign(fields.size(), {});
    }
};

int64_t getIntOption(const case_insensitive_map_t<Value>& options, const std::string& key,
    int64_t defaultValue) {
    auto it = options.find(key);
    if (it == options.end()) {
        return defaultValue;
    }
    return std::stoll(it->second.toString());
}

std::string getStringOption(const case_insensitive_map_t<Value>& options, const std::string& key) {
    auto it = options.find(key);
    return it == options.end() ? "" : it->second.toString();
}

std::unique_ptr<ExportFuncBindData> garCopyBind(ExportFuncBindInput& input) {
    auto bindData = std::make_unique<GarCopyBindData>(input.columnNames, input.filePath);
    const auto& options = input.parsingOptions;
    for (const auto& [key, _] : options) {
        static const std::vector<std::string> known{"type", "src", "dst", "primary_key",
            "chunk_size", "src_chunk_size", "dst_chunk_size", "src_count", "dst_count"};
        if (std::find(known.begin(), known.end(), StringUtils::getLower(key)) == known.end()) {
            throw RuntimeException("Unknown COPY TO GraphAr option: " + key);
        }
    }
    bindData->type = getStringOption(options, "type");
    bindData->srcType = getStringOption(options, "src");
    bindData->dstType = getStringOption(options, "dst");
    bindData->primaryKey = getStringOption(options, "primary_key");
    if (bindData->type.empty()) {
        bindData->type = std::filesystem::path{input.filePath}.stem().string();
    }
    if (bindData->srcType.empty() != bindData->dstType.empty()) {
        throw RuntimeException("COPY TO GraphAr: edge export needs both 'src' and 'dst'");
    }
    const auto& names = bindData->columnNames;
    if (bindData->isEdge()) {
        if (names.size() < 2 || names[0] != GraphArConstants::SRC_INDEX_COL ||
            names[1] != GraphArConstants::DST_INDEX_COL) {
            throw RuntimeException(std::format("COPY TO GraphAr: an edge export must return {} "
                                               "and {} as its first two columns",
                GraphArConstants::SRC_INDEX_COL, GraphArConstants::DST_INDEX_COL));
        }
        bindData->chunkSize = getIntOption(options, "chunk_size", DEFAULT_EDGE_CHUNK_SIZE);
        bindData->srcChunkSize = getIntOption(options, "src_chunk_size", DEFAULT_VERTEX_CHUNK_SIZE);
        bindData->dstChunkSize = getIntOption(options, "dst_chunk_size", DEFAULT_VERTEX_CHUNK_SIZE);
        bindData->srcCount = getIntOption(options, "src_count", -1);
        bindData->dstCount = getIntOption(options, "dst_count", -1);
    } else {
        if (names.empty() || names[0] != GraphArConstants::VERTEX_INDEX_COL) {
            throw RuntimeException(
                std::format("COPY TO GraphAr: a vertex export must return {} as its first column",
                    GraphArConstants::VERTEX_INDEX_COL));
        }
        bindData->chunkSize = getIntOption(options, "chunk_size", DEFAULT_VERTEX_CHUNK_SIZE);
    }
    if (bindData->chunkSize <= 0 || bindData->srcChunkSize <= 0 || bindData->dstChunkSize <= 0) {
        throw RuntimeException("COPY TO GraphAr: chunk sizes must be positive");
    }
    return bindData;
}

void garCopyInitSharedState(ExportFuncSharedState& sharedState, main::ClientContext& context,
    ExportFuncBindData& bindData) {
    sharedState.init(context, bindData);
}

std::unique_ptr<ExportFuncLocalState> garCopyInitLocalState(main::ClientContext&,
    const ExportFuncBindData& bindData, std::vector<bool>) {
    auto localState = std::make_unique<GarCopyLocalState>();
    for (const auto& type : bindData.types) {
        localState->builders.push_back(unwrapArrow(
            arrow::MakeBuilder(GraphArUtils::toArrowType(type)), "creating arrow builder"));
    }
    return localState;
}

void garCopySink(ExportFuncSharedState&, ExportFuncLocalState& localState,
    const ExportFuncBindData&, std::vector<std::shared_ptr<ValueVector>> inputVectors) {
    auto& state = localState.cast<GarCopyLocalState>();
    // Flat vectors contribute one value to every row; unflat vectors (sharing one state)
    // determine the rows.
    const ValueVector* unflat = nullptr;
    for (auto& vector : inputVectors) {
        if (!vector->state->isFlat()) {
            unflat = vector.get();
            break;
        }
    }
    const auto numRows = unflat ? unflat->state->getSelVector().getSelSize() : 1;
    for (sel_t row = 0; row < numRows; ++row) {
        for (auto col = 0u; col < inputVectors.size(); ++col) {
            const auto& vector = *inputVectors[col];
            const auto& sel = vector.state->getSelVector();
            const auto pos = vector.state->isFlat() ? sel[0] : sel[row];
            appendValue(*state.builders[col], vector, pos);
        }
    }
}

void garCopyCombine(ExportFuncSharedState& sharedState, ExportFuncLocalState& localState) {
    auto& shared = sharedState.cast<GarCopySharedState>();
    auto& state = localState.cast<GarCopyLocalState>();
    std::vector<std::shared_ptr<arrow::Array>> arrays;
    for (auto& builder : state.builders) {
        arrays.push_back(unwrapArrow(builder->Finish(), "finishing arrow builder"));
    }
    std::lock_guard lock{shared.mtx};
    for (auto i = 0u; i < arrays.size(); ++i) {
        shared.chunks[i].push_back(std::move(arrays[i]));
    }
}

std::shared_ptr<arrow::Table> collectTable(GarCopySharedState& shared) {
    std::vector<std::shared_ptr<arrow::ChunkedArray>> columns;
    for (auto i = 0u; i < shared.fields.size(); ++i) {
        columns.push_back(std::make_shared<arrow::ChunkedArray>(std::move(shared.chunks[i]),
            shared.fields[i]->type()));
    }
    auto table = arrow::Table::Make(arrow::schema(shared.fields), columns);
    return unwrapArrow(table->CombineChunks(), "combining arrow chunks");
}

std::shared_ptr<arrow::Table> takeRows(const std::shared_ptr<arrow::Table>& table,
    const std::vector<int64_t>& rows) {
    ensureArrowCompute();
    arrow::Int64Builder builder;
    checkArrow(builder.AppendValues(rows), "building permutation");
    auto indices = unwrapArrow(builder.Finish(), "building permutation");
    auto taken = unwrapArrow(arrow::compute::Take(table, indices), "reordering rows");
    return unwrapArrow(taken.table()->CombineChunks(), "combining arrow chunks");
}

const arrow::Int64Array& int64Column(const std::shared_ptr<arrow::Table>& table, int i) {
    return static_cast<const arrow::Int64Array&>(*table->column(i)->chunk(0));
}

std::vector<graphar::Property> propertiesOf(const std::shared_ptr<arrow::Schema>& schema,
    int firstProperty, const std::string& primaryKey) {
    std::vector<graphar::Property> properties;
    for (int i = firstProperty; i < schema->num_fields(); ++i) {
        const auto& field = schema->field(i);
        properties.emplace_back(field->name(),
            graphar::DataType::ArrowDataTypeToDataType(field->type()),
            field->name() == primaryKey /* is_primary */);
    }
    return properties;
}

void writeVertices(const GarCopyBindData& bindData, GarCopySharedState& shared) {
    auto table = collectTable(shared);
    const auto numRows = table->num_rows();
    // Rows arrive in any order; GraphAr stores vertex i at row i, so the vertex indices must
    // be exactly 0..n-1 (true for tables without deleted nodes).
    std::vector<int64_t> rowOfVertex(numRows, -1);
    if (numRows > 0) {
        const auto& index = int64Column(table, 0);
        for (int64_t row = 0; row < numRows; ++row) {
            const auto vertex = index.Value(row);
            if (vertex < 0 || vertex >= numRows || rowOfVertex[vertex] != -1) {
                throw RuntimeException("COPY TO GraphAr: vertex indices of '" + bindData.type +
                                       "' are not dense (does the table have deleted nodes?)");
            }
            rowOfVertex[vertex] = row;
        }
        table = takeRows(table, rowOfVertex);
    }
    table = unwrapArrow(table->RemoveColumn(0), "dropping index column");

    graphar::PropertyGroupVector groups;
    auto properties = propertiesOf(table->schema(), 0, bindData.primaryKey);
    if (!properties.empty()) {
        groups.push_back(graphar::CreatePropertyGroup(properties, graphar::FileType::PARQUET));
    }
    auto vertexInfo = graphar::CreateVertexInfo(bindData.type, bindData.chunkSize, groups, {},
        "vertex/" + bindData.type + "/", infoVersion());
    const auto prefix = shared.dir + "/";
    auto writer = GraphArUtils::unwrap(graphar::VertexPropertyWriter::Make(vertexInfo, prefix),
        "creating vertex writer");
    if (numRows > 0 && !groups.empty()) {
        GraphArUtils::check(writer->WriteTable(table, 0), "writing vertex chunks");
    }
    GraphArUtils::check(writer->WriteVerticesNum(numRows), "writing vertex count");
    GraphArUtils::check(vertexInfo->Save(prefix + vertexYamlName(bindData.type)),
        "saving vertex info");
}

// Writes one ordered adjacency list (CSR when ordered_by_source, CSC when ordered_by_dest).
void writeAdjList(const GarCopyBindData& bindData, const std::shared_ptr<graphar::EdgeInfo>& info,
    const std::string& prefix, const std::shared_ptr<arrow::Table>& edges,
    graphar::AdjListType type) {
    const auto bySource = type == graphar::AdjListType::ordered_by_source;
    const auto keyCol = bySource ? 0 : 1;
    const auto otherCol = bySource ? 1 : 0;
    const auto numVertices = bySource ? bindData.srcCount : bindData.dstCount;
    const auto vertexChunkSize = bySource ? bindData.srcChunkSize : bindData.dstChunkSize;
    const auto numEdges = edges->num_rows();

    // Sort by (key vertex, other vertex), stable for parallel edges.
    std::vector<int64_t> order(numEdges);
    std::iota(order.begin(), order.end(), 0);
    std::shared_ptr<arrow::Table> sorted = edges;
    if (numEdges > 0) {
        const auto& key = int64Column(edges, keyCol);
        const auto& other = int64Column(edges, otherCol);
        std::stable_sort(order.begin(), order.end(), [&](int64_t a, int64_t b) {
            return std::make_pair(key.Value(a), other.Value(a)) <
                   std::make_pair(key.Value(b), other.Value(b));
        });
        sorted = takeRows(edges, order);
    }

    auto writer = GraphArUtils::unwrap(graphar::EdgeChunkWriter::Make(info, prefix, type),
        "creating edge writer");
    GraphArUtils::check(writer->WriteVerticesNum(numVertices), "writing vertex count");
    const auto numChunks = (numVertices + vertexChunkSize - 1) / vertexChunkSize;
    int64_t row = 0;
    for (int64_t chunk = 0; chunk < numChunks; ++chunk) {
        const auto firstVertex = chunk * vertexChunkSize;
        const auto numInChunk = std::min(vertexChunkSize, numVertices - firstVertex);
        // Local CSR offsets of this vertex chunk: numInChunk + 1 entries starting at 0.
        arrow::Int64Builder offsets;
        const auto chunkStartRow = row;
        for (int64_t v = firstVertex; v < firstVertex + numInChunk; ++v) {
            checkArrow(offsets.Append(row - chunkStartRow), "building offsets");
            while (row < numEdges && int64Column(sorted, keyCol).Value(row) == v) {
                ++row;
            }
        }
        checkArrow(offsets.Append(row - chunkStartRow), "building offsets");
        auto offsetArray = unwrapArrow(offsets.Finish(), "building offsets");
        auto offsetTable = arrow::Table::Make(
            arrow::schema({arrow::field(GraphArConstants::OFFSET_COL, arrow::int64())}),
            {offsetArray});
        GraphArUtils::check(writer->WriteOffsetChunk(offsetTable, chunk), "writing offsets");
        const auto numChunkEdges = row - chunkStartRow;
        GraphArUtils::check(writer->WriteEdgesNum(chunk, numChunkEdges), "writing edge count");
        if (numChunkEdges > 0) {
            GraphArUtils::check(
                writer->WriteTable(sorted->Slice(chunkStartRow, numChunkEdges), chunk, 0),
                "writing adjacency list chunks");
        }
    }
    if (row != numEdges) {
        throw RuntimeException(
            "COPY TO GraphAr: edge endpoints of '" + bindData.type + "' exceed the vertex count");
    }
}

void writeEdges(const GarCopyBindData& bindData, GarCopySharedState& shared) {
    if (bindData.srcCount < 0 || bindData.dstCount < 0) {
        throw RuntimeException(
            "COPY TO GraphAr: edge export needs the 'src_count' and 'dst_count' options");
    }
    auto table = collectTable(shared);
    graphar::PropertyGroupVector groups;
    auto properties = propertiesOf(table->schema(), 2, "");
    if (!properties.empty()) {
        groups.push_back(graphar::CreatePropertyGroup(properties, graphar::FileType::PARQUET));
    }
    graphar::AdjacentListVector adjLists{
        graphar::CreateAdjacentList(graphar::AdjListType::ordered_by_source,
            graphar::FileType::PARQUET),
        graphar::CreateAdjacentList(graphar::AdjListType::ordered_by_dest,
            graphar::FileType::PARQUET)};
    const auto triple = edgeTriple(bindData.srcType, bindData.type, bindData.dstType);
    auto edgeInfo = graphar::CreateEdgeInfo(bindData.srcType, bindData.type, bindData.dstType,
        bindData.chunkSize, bindData.srcChunkSize, bindData.dstChunkSize, true /* directed */,
        adjLists, groups, "edge/" + triple + "/", infoVersion());
    const auto prefix = shared.dir + "/";
    writeAdjList(bindData, edgeInfo, prefix, table, graphar::AdjListType::ordered_by_source);
    writeAdjList(bindData, edgeInfo, prefix, table, graphar::AdjListType::ordered_by_dest);
    GraphArUtils::check(edgeInfo->Save(prefix + edgeYamlName(triple)), "saving edge info");
}

// The export function interface does not pass the bind data to finalize, so the shared state
// keeps a copy of it.
struct GarCopySharedStateWithBindData final : ExportFuncSharedState {
    GarCopySharedState state;
    std::unique_ptr<ExportFuncBindData> bindData;

    void init(main::ClientContext& context, const ExportFuncBindData& bindData_) override {
        state.init(context, bindData_);
        bindData = bindData_.copy();
    }
};

std::shared_ptr<ExportFuncSharedState> createSharedState() {
    return std::make_shared<GarCopySharedStateWithBindData>();
}

void combine(ExportFuncSharedState& sharedState, ExportFuncLocalState& localState) {
    garCopyCombine(sharedState.cast<GarCopySharedStateWithBindData>().state, localState);
}

void finalize(ExportFuncSharedState& sharedState) {
    auto& shared = sharedState.cast<GarCopySharedStateWithBindData>();
    const auto& bindData = shared.bindData->constCast<GarCopyBindData>();
    if (bindData.isEdge()) {
        writeEdges(bindData, shared.state);
    } else {
        writeVertices(bindData, shared.state);
    }
}

// ---------------------------------------------------------------------------------------------
// CALL graphar_export('<dir>', '<name>')
// ---------------------------------------------------------------------------------------------

struct GraphArExportBindData final : TableFuncBindData {
    std::string dir;
    std::string graphName;
    int64_t vertexChunkSize;
    int64_t edgeChunkSize;

    GraphArExportBindData(std::string dir, std::string graphName, int64_t vertexChunkSize,
        int64_t edgeChunkSize)
        : TableFuncBindData{binder::expression_vector{}, 0}, dir{std::move(dir)},
          graphName{std::move(graphName)}, vertexChunkSize{vertexChunkSize},
          edgeChunkSize{edgeChunkSize} {}

    std::unique_ptr<TableFuncBindData> copy() const override {
        return std::make_unique<GraphArExportBindData>(*this);
    }
};

std::unique_ptr<TableFuncBindData> exportBind(main::ClientContext* context,
    const TableFuncBindInput* input) {
    auto dir = GraphArUtils::resolvePath(context, input->getValue(0).toString());
    auto graphName = input->getValue(1).toString();
    auto vertexChunkSize = DEFAULT_VERTEX_CHUNK_SIZE;
    auto edgeChunkSize = DEFAULT_EDGE_CHUNK_SIZE;
    for (const auto& [key, value] : input->optionalParams) {
        const auto lower = StringUtils::getLower(key);
        if (lower == "vertex_chunk_size") {
            vertexChunkSize = std::stoll(value.toString());
        } else if (lower == "edge_chunk_size") {
            edgeChunkSize = std::stoll(value.toString());
        } else {
            throw RuntimeException("Unknown graphar_export option: " + key);
        }
    }
    if (vertexChunkSize <= 0 || edgeChunkSize <= 0) {
        throw RuntimeException("graphar_export: chunk sizes must be positive");
    }
    return std::make_unique<GraphArExportBindData>(std::move(dir), std::move(graphName),
        vertexChunkSize, edgeChunkSize);
}

std::string exportQuery(main::ClientContext& context, const TableFuncBindData& bindData) {
    const auto& data = *bindData.constPtrCast<GraphArExportBindData>();
    auto transaction = transaction::Transaction::Get(context);
    auto catalog = catalog::Catalog::Get(context);
    auto storageManager = storage::StorageManager::Get(context);
    auto q = [](const std::string& s) { return GraphArUtils::quoteIdentifier(s); };
    auto s = [](const std::string& v) { return GraphArUtils::quoteString(v); };
    auto checkType = [](const std::string& table, const binder::PropertyDefinition& property) {
        if (!GraphArUtils::toGraphArType(property.getType()) ||
            property.getType().getLogicalTypeID() == LogicalTypeID::LIST) {
            throw RuntimeException("graphar_export: property " + table + "." + property.getName() +
                                   " has type " + property.getType().toString() +
                                   " which cannot be exported to GraphAr yet");
        }
    };

    std::string query;
    std::vector<std::string> vertexTypes;
    std::vector<std::string> edgeTriples;
    std::unordered_map<table_id_t, std::pair<std::string, row_idx_t>> nodeTables;
    for (auto* entry : catalog->getNodeTableEntries(transaction, false /* useInternal */)) {
        const auto& name = entry->getName();
        const auto numRows =
            storageManager->getTable(entry->getTableID())->getNumTotalRows(transaction);
        nodeTables.emplace(entry->getTableID(), std::make_pair(name, numRows));
        std::string returns =
            std::format("offset(id(n)) AS {}", q(GraphArConstants::VERTEX_INDEX_COL));
        for (const auto& property : entry->getProperties()) {
            checkType(name, property);
            returns += std::format(", n.{} AS {}", q(property.getName()), q(property.getName()));
        }
        query += std::format("COPY (MATCH (n:{}) RETURN {}) TO {} (type = {}, primary_key = {}, "
                             "chunk_size = {});",
            q(name), returns, s(data.dir + "/" + name + ".vertex.gar"), s(name),
            s(entry->getPrimaryKeyName()), data.vertexChunkSize);
        vertexTypes.push_back(name);
    }
    for (auto* entry : catalog->getRelGroupEntries(transaction, false /* useInternal */)) {
        const auto& name = entry->getName();
        for (const auto& info : entry->getRelEntryInfos()) {
            const auto& [srcName, srcCount] = nodeTables.at(info.nodePair.srcTableID);
            const auto& [dstName, dstCount] = nodeTables.at(info.nodePair.dstTableID);
            std::string returns = std::format("offset(id(a)) AS {}, offset(id(b)) AS {}",
                q(GraphArConstants::SRC_INDEX_COL), q(GraphArConstants::DST_INDEX_COL));
            for (const auto& property : entry->getProperties()) {
                if (property.getType().getLogicalTypeID() == LogicalTypeID::INTERNAL_ID) {
                    continue;
                }
                checkType(name, property);
                returns +=
                    std::format(", e.{} AS {}", q(property.getName()), q(property.getName()));
            }
            const auto triple = edgeTriple(srcName, name, dstName);
            query += std::format("COPY (MATCH (a:{})-[e:{}]->(b:{}) RETURN {}) TO {} (src = {}, "
                                 "type = {}, dst = {}, chunk_size = {}, src_chunk_size = {}, "
                                 "dst_chunk_size = {}, src_count = {}, dst_count = {});",
                q(srcName), q(name), q(dstName), returns, s(data.dir + "/" + triple + ".edge.gar"),
                s(srcName), s(name), s(dstName), data.edgeChunkSize, data.vertexChunkSize,
                data.vertexChunkSize, srcCount, dstCount);
            edgeTriples.push_back(triple);
        }
    }
    auto list = [&](const std::vector<std::string>& values) {
        std::string result = "[";
        for (auto i = 0u; i < values.size(); ++i) {
            result += (i ? ", " : "") + s(values[i]);
        }
        return result + "]";
    };
    query += std::format("CALL graphar_export_finalize({}, {}, {}, {}) RETURN *;", s(data.dir),
        s(data.graphName), list(vertexTypes), list(edgeTriples));
    return query;
}

// ---------------------------------------------------------------------------------------------
// CALL graphar_export_finalize('<dir>', '<name>', [vertex types], [edge triples])
// ---------------------------------------------------------------------------------------------

struct FinalizeRow {
    std::string kind;
    std::string type;
    int64_t count;
};

struct GraphArFinalizeBindData final : TableFuncBindData {
    std::string dir;
    std::string graphName;
    std::vector<std::string> vertexTypes;
    std::vector<std::string> edgeTriples;
    // Filled on first execution and shared between copies of the bind data.
    std::shared_ptr<std::vector<FinalizeRow>> rows = std::make_shared<std::vector<FinalizeRow>>();
    std::shared_ptr<std::string> graphInfoPath = std::make_shared<std::string>();

    GraphArFinalizeBindData(binder::expression_vector columns, std::string dir,
        std::string graphName, std::vector<std::string> vertexTypes,
        std::vector<std::string> edgeTriples)
        : TableFuncBindData{std::move(columns), vertexTypes.size() + edgeTriples.size()},
          dir{std::move(dir)}, graphName{std::move(graphName)}, vertexTypes{std::move(vertexTypes)},
          edgeTriples{std::move(edgeTriples)} {}

    std::unique_ptr<TableFuncBindData> copy() const override {
        return std::make_unique<GraphArFinalizeBindData>(*this);
    }
};

std::vector<std::string> stringList(const Value& value) {
    std::vector<std::string> result;
    for (auto i = 0u; i < NestedVal::getChildrenSize(&value); ++i) {
        result.push_back(NestedVal::getChildVal(&value, i)->toString());
    }
    return result;
}

std::string readFile(const std::string& path) {
    std::ifstream in{path};
    if (!in) {
        throw RuntimeException("Cannot read " + path);
    }
    return std::string{std::istreambuf_iterator<char>{in}, std::istreambuf_iterator<char>{}};
}

std::unique_ptr<TableFuncBindData> finalizeBind(main::ClientContext* context,
    const TableFuncBindInput* input) {
    std::vector<std::string> names{"kind", "graphar_type", "count", "graph_info"};
    std::vector<LogicalType> types;
    types.push_back(LogicalType::STRING());
    types.push_back(LogicalType::STRING());
    types.push_back(LogicalType::INT64());
    types.push_back(LogicalType::STRING());
    names = TableFunction::extractYieldVariables(names, input->yieldVariables);
    auto columns = input->binder->createVariables(names, types);
    return std::make_unique<GraphArFinalizeBindData>(std::move(columns),
        GraphArUtils::resolvePath(context, input->getValue(0).toString()),
        input->getValue(1).toString(), stringList(input->getValue(2)),
        stringList(input->getValue(3)));
}

// Writes the graph YAML referencing the vertex/edge YAMLs written by the COPY TO statements,
// then reads the counts back through GraphAr as a sanity check of what was written.
void writeGraphInfo(main::ClientContext* context, GraphArFinalizeBindData& data) {
    const auto prefix = data.dir + "/";
    graphar::VertexInfoVector vertexInfos;
    graphar::EdgeInfoVector edgeInfos;
    for (const auto& type : data.vertexTypes) {
        vertexInfos.push_back(
            GraphArUtils::unwrap(graphar::VertexInfo::Load(readFile(prefix + vertexYamlName(type))),
                "loading vertex info of " + type));
    }
    for (const auto& triple : data.edgeTriples) {
        edgeInfos.push_back(
            GraphArUtils::unwrap(graphar::EdgeInfo::Load(readFile(prefix + edgeYamlName(triple))),
                "loading edge info of " + triple));
    }
    auto graphInfo =
        graphar::CreateGraphInfo(data.graphName, vertexInfos, edgeInfos, {}, prefix, infoVersion());
    auto yaml = GraphArUtils::unwrap(graphInfo->Dump(), "dumping graph info");
    // Drop the absolute prefix so the dataset stays relocatable: GraphInfo::Load resolves
    // data files relative to the graph YAML when it has no prefix.
    std::string relocatable;
    std::istringstream lines{yaml};
    for (std::string line; std::getline(lines, line);) {
        if (!line.starts_with("prefix:")) {
            relocatable += line + "\n";
        }
    }
    const auto graphInfoPath = prefix + data.graphName + ".graph.yml";
    {
        std::ofstream out{graphInfoPath};
        out << relocatable;
        if (!out) {
            throw RuntimeException("Cannot write " + graphInfoPath);
        }
    }
    GraphArUtils::clearGraphCache();
    auto graph = GraphArUtils::loadGraph(context, graphInfoPath);
    auto& rows = *data.rows;
    for (const auto& type : data.vertexTypes) {
        auto vertex = graph->info->GetVertexInfo(type);
        rows.push_back({"NODE", type,
            graph->readCount(GraphArUtils::unwrap(vertex->GetVerticesNumFilePath(), "count"))});
    }
    for (const auto& edge : graph->info->GetEdgeInfos()) {
        const auto type = graphar::AdjListType::ordered_by_source;
        const auto numVertices =
            graph->readCount(GraphArUtils::unwrap(edge->GetVerticesNumFilePath(type), "count"));
        const auto numChunks =
            (numVertices + edge->GetSrcChunkSize() - 1) / edge->GetSrcChunkSize();
        int64_t numEdges = 0;
        for (int64_t chunk = 0; chunk < numChunks; ++chunk) {
            numEdges += graph->readCount(
                GraphArUtils::unwrap(edge->GetEdgesNumFilePath(chunk, type), "count"));
        }
        rows.push_back({"REL",
            edgeTriple(edge->GetSrcType(), edge->GetEdgeType(), edge->GetDstType()), numEdges});
    }
    *data.graphInfoPath = graphInfoPath;
}

offset_t finalizeTableFunc(const TableFuncMorsel& morsel, const TableFuncInput& input,
    DataChunk& output) {
    auto& data = dynamic_cast_checked<GraphArFinalizeBindData&>(*input.bindData);
    if (data.graphInfoPath->empty()) {
        // Single-threaded (canParallelFunc = false): the first morsel does the work.
        writeGraphInfo(input.context->clientContext, data);
    }
    const auto numRows = morsel.getMorselSize();
    for (auto i = 0u; i < numRows; ++i) {
        const auto& row = (*data.rows)[morsel.startOffset + i];
        output.getValueVectorMutable(0).setValue(i, row.kind);
        output.getValueVectorMutable(1).setValue(i, row.type);
        output.getValueVectorMutable(2).setValue<int64_t>(i, row.count);
        output.getValueVectorMutable(3).setValue(i, *data.graphInfoPath);
    }
    return numRows;
}

std::vector<LogicalType> finalizeInputTypes(const binder::expression_vector&) {
    std::vector<LogicalType> types;
    types.push_back(LogicalType::STRING());
    types.push_back(LogicalType::STRING());
    types.push_back(LogicalType::LIST(LogicalType::STRING()));
    types.push_back(LogicalType::LIST(LogicalType::STRING()));
    return types;
}

} // namespace

function_set GraphArCopyToFunction::getFunctionSet() {
    function_set functionSet;
    auto func = std::make_unique<ExportFunction>(name);
    func->bind = garCopyBind;
    func->initLocalState = garCopyInitLocalState;
    func->createSharedState = createSharedState;
    func->initSharedState = garCopyInitSharedState;
    func->sink = garCopySink;
    func->combine = combine;
    func->finalize = finalize;
    functionSet.push_back(std::move(func));
    return functionSet;
}

function_set GraphArExportFunction::getFunctionSet() {
    function_set functionSet;
    auto func = std::make_unique<TableFunction>(name,
        std::vector{LogicalTypeID::STRING, LogicalTypeID::STRING});
    func->bindFunc = exportBind;
    func->tableFunc = TableFunction::emptyTableFunc;
    func->initSharedStateFunc = SimpleTableFunc::initSharedState;
    func->initLocalStateFunc = TableFunction::initEmptyLocalState;
    func->rewriteFunc = exportQuery;
    func->canParallelFunc = [] { return false; };
    functionSet.push_back(std::move(func));
    return functionSet;
}

function_set GraphArExportFinalizeFunction::getFunctionSet() {
    function_set functionSet;
    auto func = std::make_unique<TableFunction>(name,
        std::vector{LogicalTypeID::STRING, LogicalTypeID::STRING, LogicalTypeID::LIST,
            LogicalTypeID::LIST});
    func->bindFunc = finalizeBind;
    func->tableFunc = SimpleTableFunc::getTableFunc(finalizeTableFunc);
    func->initSharedStateFunc = SimpleTableFunc::initSharedState;
    func->initLocalStateFunc = TableFunction::initEmptyLocalState;
    func->inferInputTypes = finalizeInputTypes;
    func->canParallelFunc = [] { return false; };
    functionSet.push_back(std::move(func));
    return functionSet;
}

} // namespace graphar_extension
} // namespace lbug
