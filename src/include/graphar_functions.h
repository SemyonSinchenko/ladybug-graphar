#pragma once

#include "function/function.h"

namespace lbug {
namespace graphar_extension {

// CALL graphar_attach('<graph.yml>')
// Creates one read-only node table per GraphAr vertex type and one rel table per edge type,
// all backed by the GraphAr files in place (WITH (format = 'graphar', storage = '<yml>')).
struct GraphArAttachFunction {
    static constexpr const char* name = "GRAPHAR_ATTACH";

    static function::function_set getFunctionSet();
};

// CALL graphar_export('<dir>', '<graph name>' [, vertex_chunk_size, edge_chunk_size])
// Writes every node and rel table of the database as a GraphAr graph (parquet chunks, CSR
// and CSC adjacency lists). Expands into one COPY ... TO '<...>.gar' per table followed by
// graphar_export_finalize.
struct GraphArExportFunction {
    static constexpr const char* name = "GRAPHAR_EXPORT";

    static function::function_set getFunctionSet();
};

// CALL graphar_export_finalize('<dir>', '<graph name>', [vertex types], [edge triples])
// Writes the graph YAML that references the vertex/edge YAMLs written by COPY TO '*.gar'.
struct GraphArExportFinalizeFunction {
    static constexpr const char* name = "GRAPHAR_EXPORT_FINALIZE";

    static function::function_set getFunctionSet();
};

// COPY (<query>) TO '<dir>/<name>.gar' (...): writes one GraphAr vertex or edge type.
struct GraphArCopyToFunction {
    static constexpr const char* name = "COPY_GAR";

    static function::function_set getFunctionSet();
};

} // namespace graphar_extension
} // namespace lbug
