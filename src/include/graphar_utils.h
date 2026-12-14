#pragma once

#include <memory>
#include <string>
#include <vector>

#include "common/exception/runtime.h"
#include "common/types/types.h"

// GraphAr headers pull in Arrow; keep them out of Ladybug-facing headers where possible.
#include "graphar/fwd.h"

namespace arrow {
class Array;
class ChunkedArray;
class DataType;
class Table;
} // namespace arrow

namespace lbug {
namespace common {
class ValueVector;
}
namespace main {
class ClientContext;
}

namespace graphar_extension {

struct GraphArConstants {
    static constexpr const char* FORMAT_NAME = "graphar";
    // Name of the dst/src index columns of GraphAr adjacency list chunks.
    static constexpr const char* SRC_INDEX_COL = "_graphArSrcIndex";
    static constexpr const char* DST_INDEX_COL = "_graphArDstIndex";
    static constexpr const char* OFFSET_COL = "_graphArOffset";
    static constexpr const char* VERTEX_INDEX_COL = "_graphArVertexIndex";
};

// A loaded graph: the GraphAr metadata plus the filesystem that serves its data files.
struct GraphArGraph {
    std::string graphInfoPath; // absolute path / URI of the graph YAML
    std::shared_ptr<graphar::GraphInfo> info;
    std::shared_ptr<graphar::FileSystem> fs;
    std::string prefix; // absolute data prefix (filesystem path, ends with '/')

    std::shared_ptr<arrow::Table> readTable(const std::string& relPath, graphar::FileType fileType,
        const std::vector<std::string>& columns) const;
    int64_t readCount(const std::string& relPath) const;
};

struct GraphArUtils {
    // Resolves `path` against the client's working directory (GraphAr requires absolute
    // paths) and loads the graph YAML. Results are cached per resolved path.
    static std::shared_ptr<const GraphArGraph> loadGraph(main::ClientContext* context,
        const std::string& path);
    static std::string resolvePath(main::ClientContext* context, const std::string& path);
    static void clearGraphCache();

    // Throws a Ladybug RuntimeException for GraphAr errors.
    static void check(const graphar::Status& status, const std::string& what);
    template<typename T>
    static T unwrap(graphar::Result<T>&& result, const std::string& what) {
        if (!result.has_value()) {
            check(result.error(), what);
        }
        return std::move(result).value();
    }

    static common::LogicalType toLogicalType(const graphar::DataType& type);
    // Returns nullptr when the Ladybug type has no GraphAr counterpart.
    static std::shared_ptr<graphar::DataType> toGraphArType(const common::LogicalType& type);

    // Arrow type GraphAr data of the given Ladybug type is read as / written with. Throws for
    // types the extension cannot exchange with GraphAr.
    static std::shared_ptr<arrow::DataType> toArrowType(const common::LogicalType& type);
    // Casts a column read from a GraphAr file to the physical type the declared Ladybug type
    // expects (files may legitimately use e.g. utf8 vs large_utf8 or another timestamp unit).
    static std::shared_ptr<arrow::Array> conform(std::shared_ptr<arrow::Array> array,
        const common::LogicalType& type);

    // Converts rows [offset, offset + length) of `array` into positions [0, length) of `out`.
    static void copyToVector(const std::shared_ptr<arrow::Array>& array, int64_t offset,
        int64_t length, common::ValueVector& out);
    // Combines a column read from a GraphAr chunk file into one contiguous array (a no-op
    // for the common single-chunk case).
    static std::shared_ptr<arrow::Array> combine(
        const std::shared_ptr<arrow::ChunkedArray>& column);

    // Ladybug identifiers are case-insensitive; GraphAr names are case-sensitive.
    static std::string quoteIdentifier(const std::string& name);
    // Cypher string literal.
    static std::string quoteString(const std::string& value);
};

} // namespace graphar_extension
} // namespace lbug
