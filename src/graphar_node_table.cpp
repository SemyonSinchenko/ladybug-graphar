#include "graphar_node_table.h"

#include <algorithm>
#include <map>

#include "arrow/api.h"
#include "common/cast.h"
#include "common/string_utils.h"
#include "common/vector/value_vector.h"
#include "graphar/graph_info.h"
#include "main/client_context.h"
#include "storage/storage_manager.h"
#include "transaction/transaction.h"

using namespace lbug::catalog;
using namespace lbug::common;
using namespace lbug::storage;
using namespace lbug::transaction;

namespace lbug {
namespace graphar_extension {

static std::shared_ptr<graphar::VertexInfo> findVertexInfo(const GraphArGraph& graph,
    const std::string& tableName) {
    if (auto info = graph.info->GetVertexInfo(tableName)) {
        return info;
    }
    for (const auto& info : graph.info->GetVertexInfos()) {
        if (StringUtils::caseInsensitiveEquals(info->GetType(), tableName)) {
            return info;
        }
    }
    throw RuntimeException(
        "GraphAr graph '" + graph.graphInfoPath + "' has no vertex type '" + tableName + "'");
}

GraphArNodeTable::GraphArNodeTable(const StorageManager* storageManager,
    const NodeTableCatalogEntry* nodeTableEntry, MemoryManager* memoryManager,
    main::ClientContext* context)
    : ColumnarNodeTableBase{storageManager, nodeTableEntry, memoryManager,
          std::make_unique<GraphArNodeTableScanSharedState>()} {
    graph = GraphArUtils::loadGraph(context, nodeTableEntry->getStorage());
    vertexInfo = findVertexInfo(*graph, nodeTableEntry->getName());
    chunkSize = vertexInfo->GetChunkSize();
    if (chunkSize <= 0) {
        throw RuntimeException(
            "GraphAr vertex type '" + vertexInfo->GetType() + "' has an invalid chunk size");
    }
    // Every declared property must exist in the GraphAr vertex type with the same type.
    // Declaring a subset of the GraphAr properties is fine.
    for (auto i = 0u; i < nodeTableEntry->getNumProperties(); ++i) {
        const auto& prop = nodeTableEntry->getProperty(i);
        if (!vertexInfo->HasProperty(prop.getName())) {
            throw RuntimeException("GraphAr vertex type '" + vertexInfo->GetType() +
                                   "' has no property '" + prop.getName() + "'");
        }
        auto garType = GraphArUtils::unwrap(vertexInfo->GetPropertyType(prop.getName()),
            "resolving property type");
        auto expected = GraphArUtils::toLogicalType(*garType);
        if (expected != prop.getType()) {
            throw RuntimeException("GraphAr property '" + vertexInfo->GetType() + "." +
                                   prop.getName() + "' has type " + expected.toString() +
                                   " but node table '" + nodeTableEntry->getName() + "' declares " +
                                   prop.getType().toString());
        }
    }
    numVertices = static_cast<row_idx_t>(graph->readCount(
        GraphArUtils::unwrap(vertexInfo->GetVerticesNumFilePath(), "resolving vertex count")));
}

void GraphArNodeTable::initializeScanCoordination(const Transaction* transaction) {
    static_cast<GraphArNodeTableScanSharedState*>(tableScanSharedState.get())
        ->reset(static_cast<int64_t>(getNumBatches(transaction)));
}

node_group_idx_t GraphArNodeTable::getNumBatches(const Transaction*) const {
    if (numVertices == 0) {
        return 1;
    }
    return static_cast<node_group_idx_t>((numVertices + chunkSize - 1) / chunkSize);
}

row_idx_t GraphArNodeTable::getTotalRowCount(const Transaction*) const {
    return numVertices;
}

void GraphArNodeTable::initScanState(Transaction*, TableScanState& scanState,
    [[maybe_unused]] bool resetCachedBoundNodeSelVec) const {
    auto& state = dynamic_cast_checked<GraphArNodeTableScanState&>(scanState);
    state.source = TableScanSource::COMMITTED;
    state.nodeGroupIdx = INVALID_NODE_GROUP_IDX;
    state.scanCompleted = false;
    state.chunkLoaded = false;
    state.columns.clear();
    state.cursor = 0;
    // Like the in-core columnar tables, morsels come from the table's own counter; the
    // operator's morsel index only gates how many times we are asked.
    int64_t chunkIdx = 0;
    auto* sharedState = static_cast<GraphArNodeTableScanSharedState*>(tableScanSharedState.get());
    if (!sharedState->nextMorsel(chunkIdx)) {
        state.scanCompleted = true;
        state.chunkRows = 0;
        return;
    }
    state.chunkIdx = chunkIdx;
    state.chunkStart = static_cast<offset_t>(chunkIdx) * chunkSize;
    state.chunkRows = state.chunkStart >= numVertices ?
                          0 :
                          std::min<uint64_t>(chunkSize, numVertices - state.chunkStart);
}

void GraphArNodeTable::loadChunk(GraphArNodeTableScanState& state) const {
    // Map requested output columns to GraphAr properties, grouped by property group so
    // each group file is read once with only the needed columns.
    state.columns.assign(state.outputVectors.size(), nullptr);
    std::map<std::shared_ptr<graphar::PropertyGroup>, std::vector<std::pair<size_t, std::string>>>
        byGroup;
    std::vector<const LogicalType*> types(state.outputVectors.size(), nullptr);
    for (size_t outCol = 0; outCol < state.outputVectors.size(); ++outCol) {
        const auto columnID = state.columnIDs[outCol];
        if (columnID == INVALID_COLUMN_ID || columnID == ROW_IDX_COLUMN_ID) {
            continue;
        }
        for (auto i = 0u; i < nodeTableCatalogEntry->getNumProperties(); ++i) {
            if (nodeTableCatalogEntry->getColumnID(i) != columnID) {
                continue;
            }
            const auto& property = nodeTableCatalogEntry->getProperty(i);
            auto group = vertexInfo->GetPropertyGroup(property.getName());
            byGroup[group].emplace_back(outCol, property.getName());
            types[outCol] = &property.getType();
            break;
        }
    }
    for (auto& [group, cols] : byGroup) {
        std::vector<std::string> names;
        for (auto& [_, name] : cols) {
            names.push_back(name);
        }
        auto path = GraphArUtils::unwrap(vertexInfo->GetFilePath(group, state.chunkIdx),
            "resolving vertex chunk path");
        auto table = graph->readTable(path, group->GetFileType(), names);
        if (static_cast<uint64_t>(table->num_rows()) < state.chunkRows) {
            throw RuntimeException("GraphAr vertex chunk '" + graph->prefix + path + "' has " +
                                   std::to_string(table->num_rows()) + " rows, expected " +
                                   std::to_string(state.chunkRows));
        }
        for (auto& [outCol, name] : cols) {
            auto column = table->GetColumnByName(name);
            if (!column) {
                throw RuntimeException(
                    "GraphAr vertex chunk '" + graph->prefix + path + "' has no column " + name);
            }
            state.columns[outCol] =
                GraphArUtils::conform(GraphArUtils::combine(column), *types[outCol]);
        }
    }
    state.chunkLoaded = true;
}

bool GraphArNodeTable::scanInternal(Transaction*, TableScanState& scanState) {
    auto& state = dynamic_cast_checked<GraphArNodeTableScanState&>(scanState);
    while (!state.scanCompleted && state.cursor < state.chunkRows) {
        if (!state.chunkLoaded) {
            // Skip chunks a semi-mask rules out entirely without touching their files.
            if (state.semiMask && state.semiMask->isEnabled() &&
                state.semiMask->range(state.chunkStart, state.chunkStart + state.chunkRows)
                    .empty()) {
                state.cursor = state.chunkRows;
                break;
            }
            loadChunk(state);
        }
        state.resetOutVectors();
        const auto numRows =
            std::min<uint64_t>(DEFAULT_VECTOR_CAPACITY, state.chunkRows - state.cursor);
        const auto startOffset = state.chunkStart + state.cursor;
        auto& selVector = state.outState->getSelVectorUnsafe();
        selVector.setToUnfiltered(numRows);
        for (size_t outCol = 0; outCol < state.outputVectors.size(); ++outCol) {
            auto* vector = state.outputVectors[outCol];
            if (!vector) {
                continue;
            }
            if (state.columns[outCol]) {
                GraphArUtils::copyToVector(state.columns[outCol],
                    static_cast<int64_t>(state.cursor), static_cast<int64_t>(numRows), *vector);
            } else {
                for (auto row = 0u; row < numRows; ++row) {
                    vector->setNull(row, true);
                }
            }
        }
        const auto tableID = getTableID();
        for (auto row = 0u; row < numRows; ++row) {
            state.nodeIDVector->setValue<nodeID_t>(row, nodeID_t{startOffset + row, tableID});
        }
        state.cursor += numRows;
        NodeTable::applySemiMaskFilter(state, startOffset, numRows, selVector);
        if (selVector.getSelSize() > 0) {
            return true;
        }
    }
    return false;
}

bool GraphArNodeTable::isVisible(const Transaction*, offset_t offset) const {
    return offset < numVertices;
}

bool GraphArNodeTable::isVisibleNoLock(const Transaction*, offset_t offset) const {
    return offset < numVertices;
}

bool GraphArNodeTable::lookupPK(const Transaction* transaction, ValueVector* keyVector,
    uint64_t vectorPos, offset_t& result) const {
    // Same INTERNAL_ID fast path as the in-core columnar tables. There is no primary key
    // index over GraphAr data: equality on the primary key is planned as scan + filter.
    if (keyVector->dataType.getLogicalTypeID() == LogicalTypeID::INTERNAL_ID) {
        if (keyVector->isNull(vectorPos)) {
            return false;
        }
        const auto nodeID = keyVector->getValue<nodeID_t>(vectorPos);
        if (nodeID.tableID != tableID || nodeID.offset >= numVertices) {
            return false;
        }
        result = nodeID.offset;
        return true;
    }
    return NodeTable::lookupPK(transaction, keyVector, vectorPos, result);
}

} // namespace graphar_extension
} // namespace lbug
