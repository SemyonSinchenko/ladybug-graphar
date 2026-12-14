#include "graphar_utils.h"

#include <filesystem>
#include <mutex>
#include <unordered_map>

#include "arrow/api.h"
#include "arrow/c/bridge.h"
#include "arrow/compute/api.h"
#include "arrow/compute/initialize.h"
#include "common/arrow/arrow.h"
#include "common/arrow/arrow_converter.h"
#include "common/string_utils.h"
#include "common/vector/value_vector.h"
#include "graphar/filesystem.h"
#include "graphar/graph_info.h"
#include "graphar/reader_util.h"
#include "graphar/types.h"

using namespace lbug::common;

namespace lbug {
namespace graphar_extension {

namespace {

std::mutex graphCacheMutex;
std::unordered_map<std::string, std::shared_ptr<const GraphArGraph>> graphCache;

bool isUri(const std::string& path) {
    return path.find("://") != std::string::npos;
}

} // namespace

std::shared_ptr<arrow::Table> GraphArGraph::readTable(const std::string& relPath,
    graphar::FileType fileType, const std::vector<std::string>& columns) const {
    const auto path = prefix + relPath;
    // ReadFileToTable takes the projection by reference; keep a mutable copy alive for
    // the duration of the call.
    auto projection = columns;
    graphar::util::FilterOptions options;
    if (!projection.empty()) {
        options.columns = std::ref(projection);
    }
    return GraphArUtils::unwrap(fs->ReadFileToTable(path, fileType, options),
        "reading GraphAr chunk '" + path + "'");
}

int64_t GraphArGraph::readCount(const std::string& relPath) const {
    const auto path = prefix + relPath;
    return GraphArUtils::unwrap(fs->ReadFileToValue<graphar::IdType>(path),
        "reading GraphAr count file '" + path + "'");
}

std::string GraphArUtils::resolvePath(main::ClientContext* /*context*/, const std::string& path) {
    if (isUri(path)) {
        return path;
    }
    std::filesystem::path p{path};
    if (!path.empty() && path[0] == '~') {
        if (const char* home = std::getenv("HOME")) {
            p = std::filesystem::path{home} / path.substr(path.size() > 1 ? 2 : 1);
        }
    }
    return std::filesystem::absolute(p).lexically_normal().string();
}

std::shared_ptr<const GraphArGraph> GraphArUtils::loadGraph(main::ClientContext* context,
    const std::string& path) {
    const auto resolved = resolvePath(context, path);
    {
        std::lock_guard lock{graphCacheMutex};
        auto it = graphCache.find(resolved);
        if (it != graphCache.end()) {
            return it->second;
        }
    }
    auto graph = std::make_shared<GraphArGraph>();
    graph->graphInfoPath = resolved;
    graph->info =
        unwrap(graphar::GraphInfo::Load(resolved), "loading GraphAr graph info '" + resolved + "'");
    std::string prefixPath;
    graph->fs = unwrap(graphar::FileSystemFromUriOrPath(graph->info->GetPrefix(), &prefixPath),
        "opening GraphAr filesystem for prefix '" + graph->info->GetPrefix() + "'");
    if (!prefixPath.empty() && prefixPath.back() != '/') {
        prefixPath += '/';
    }
    graph->prefix = prefixPath;
    std::lock_guard lock{graphCacheMutex};
    auto [it, _] = graphCache.emplace(resolved, std::move(graph));
    return it->second;
}

void GraphArUtils::clearGraphCache() {
    std::lock_guard lock{graphCacheMutex};
    graphCache.clear();
}

void GraphArUtils::check(const graphar::Status& status, const std::string& what) {
    if (!status.ok()) {
        throw RuntimeException("GraphAr error while " + what + ": " + status.message());
    }
}

LogicalType GraphArUtils::toLogicalType(const graphar::DataType& type) {
    switch (type.id()) {
    case graphar::Type::BOOL:
        return LogicalType::BOOL();
    case graphar::Type::INT32:
        return LogicalType::INT32();
    case graphar::Type::INT64:
        return LogicalType::INT64();
    case graphar::Type::FLOAT:
        return LogicalType::FLOAT();
    case graphar::Type::DOUBLE:
        return LogicalType::DOUBLE();
    case graphar::Type::STRING:
        return LogicalType::STRING();
    case graphar::Type::DATE:
        return LogicalType::DATE();
    case graphar::Type::TIMESTAMP:
        // GraphAr timestamps are milliseconds since the epoch (arrow timestamp[ms]).
        return LogicalType::TIMESTAMP_MS();
    case graphar::Type::LIST:
        return LogicalType::LIST(toLogicalType(*type.value_type()));
    default:
        throw RuntimeException("Unsupported GraphAr data type: " + type.ToTypeName());
    }
}

std::shared_ptr<graphar::DataType> GraphArUtils::toGraphArType(const LogicalType& type) {
    switch (type.getLogicalTypeID()) {
    case LogicalTypeID::BOOL:
        return graphar::boolean();
    case LogicalTypeID::INT8:
    case LogicalTypeID::INT16:
    case LogicalTypeID::INT32:
    case LogicalTypeID::UINT8:
    case LogicalTypeID::UINT16:
        return graphar::int32();
    case LogicalTypeID::INT64:
    case LogicalTypeID::UINT32:
    case LogicalTypeID::SERIAL:
        return graphar::int64();
    case LogicalTypeID::FLOAT:
        return graphar::float32();
    case LogicalTypeID::DOUBLE:
        return graphar::float64();
    case LogicalTypeID::STRING:
        return graphar::string();
    case LogicalTypeID::DATE:
        return graphar::date();
    case LogicalTypeID::TIMESTAMP_MS:
        return graphar::timestamp();
    case LogicalTypeID::LIST: {
        auto child = toGraphArType(ListType::getChildType(type));
        if (!child) {
            return nullptr;
        }
        return graphar::list(child);
    }
    default:
        return nullptr;
    }
}

void GraphArUtils::copyToVector(const std::shared_ptr<arrow::Array>& array, int64_t offset,
    int64_t length, ValueVector& out) {
    auto slice = array->Slice(offset, length);
    ArrowSchema schema;
    ArrowArray cArray;
    auto status = arrow::ExportType(*slice->type(), &schema);
    if (!status.ok()) {
        throw RuntimeException("Cannot export arrow type: " + status.ToString());
    }
    status = arrow::ExportArray(*slice, &cArray);
    if (!status.ok()) {
        schema.release(&schema);
        throw RuntimeException("Cannot export arrow array: " + status.ToString());
    }
    try {
        ArrowConverter::fromArrowArray(&schema, &cArray, out);
    } catch (...) {
        cArray.release(&cArray);
        schema.release(&schema);
        throw;
    }
    cArray.release(&cArray);
    schema.release(&schema);
}

std::shared_ptr<arrow::Array> GraphArUtils::combine(
    const std::shared_ptr<arrow::ChunkedArray>& column) {
    if (column->num_chunks() == 1) {
        return column->chunk(0);
    }
    auto result = column->num_chunks() == 0 ? arrow::MakeEmptyArray(column->type()) :
                                              arrow::Concatenate(column->chunks());
    if (!result.ok()) {
        throw RuntimeException("Cannot combine arrow chunks: " + result.status().ToString());
    }
    return *result;
}

std::shared_ptr<arrow::DataType> GraphArUtils::toArrowType(const LogicalType& type) {
    switch (type.getLogicalTypeID()) {
    case LogicalTypeID::BOOL:
        return arrow::boolean();
    case LogicalTypeID::INT8:
    case LogicalTypeID::INT16:
    case LogicalTypeID::INT32:
    case LogicalTypeID::UINT8:
    case LogicalTypeID::UINT16:
        return arrow::int32();
    case LogicalTypeID::INT64:
    case LogicalTypeID::UINT32:
    case LogicalTypeID::SERIAL:
        return arrow::int64();
    case LogicalTypeID::FLOAT:
        return arrow::float32();
    case LogicalTypeID::DOUBLE:
        return arrow::float64();
    case LogicalTypeID::STRING:
        return arrow::large_utf8();
    case LogicalTypeID::DATE:
        return arrow::date32();
    case LogicalTypeID::TIMESTAMP_MS:
        return arrow::timestamp(arrow::TimeUnit::MILLI);
    case LogicalTypeID::LIST:
        return arrow::list(toArrowType(ListType::getChildType(type)));
    default:
        throw RuntimeException("Type " + type.toString() +
                               " cannot be exchanged with GraphAr (supported: BOOL, integers, "
                               "FLOAT, DOUBLE, STRING, DATE, TIMESTAMP_MS)");
    }
}

std::shared_ptr<arrow::Array> GraphArUtils::conform(std::shared_ptr<arrow::Array> array,
    const LogicalType& type) {
    auto expected = toArrowType(type);
    if (array->type()->Equals(*expected)) {
        return array;
    }
    // The Arrow converter handles both string layouts directly.
    if (type.getLogicalTypeID() == LogicalTypeID::STRING &&
        (array->type_id() == arrow::Type::STRING || array->type_id() == arrow::Type::STRING_VIEW)) {
        return array;
    }
    static std::once_flag computeInitialized;
    std::call_once(computeInitialized, [] { (void)arrow::compute::Initialize(); });
    auto result = arrow::compute::Cast(*array, expected);
    if (!result.ok()) {
        throw RuntimeException("Cannot read GraphAr column of type " + array->type()->ToString() +
                               " as " + type.toString() + ": " + result.status().ToString());
    }
    return *result;
}

std::string GraphArUtils::quoteIdentifier(const std::string& name) {
    std::string result = "`";
    for (auto c : name) {
        if (c == '`') {
            result += "``";
        } else {
            result += c;
        }
    }
    result += "`";
    return result;
}

std::string GraphArUtils::quoteString(const std::string& value) {
    std::string result = "'";
    for (auto c : value) {
        if (c == '\'' || c == '\\') {
            result += '\\';
        }
        result += c;
    }
    return result + "'";
}

} // namespace graphar_extension
} // namespace lbug
