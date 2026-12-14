#include "graphar_rel_table.h"

#include <algorithm>
#include <cstring>
#include <map>
#include <numeric>
#include <queue>

#include "arrow/api.h"
#include "catalog/catalog.h"
#include "catalog/catalog_entry/table_catalog_entry.h"
#include "common/cast.h"
#include "common/string_utils.h"
#include "common/vector/value_vector.h"
#include "graphar/graph_info.h"
#include "graphar/types.h"
#include "main/client_context.h"
#include "storage/storage_manager.h"
#include "transaction/transaction.h"

using namespace lbug::catalog;
using namespace lbug::common;
using namespace lbug::storage;
using namespace lbug::transaction;

namespace lbug {
namespace graphar_extension {

namespace {

std::string lookupTableName(main::ClientContext* context, table_id_t tableID) {
    const Transaction* transaction = context ? Transaction::Get(*context) : nullptr;
    if (!transaction) {
        transaction = &DUMMY_TRANSACTION;
    }
    return Catalog::Get(*context)->getTableCatalogEntry(transaction, tableID)->getName();
}

std::shared_ptr<graphar::EdgeInfo> findEdgeInfo(const GraphArGraph& graph,
    const std::string& srcType, const std::string& edgeType, const std::string& dstType) {
    if (auto info = graph.info->GetEdgeInfo(srcType, edgeType, dstType)) {
        return info;
    }
    for (const auto& info : graph.info->GetEdgeInfos()) {
        if (StringUtils::caseInsensitiveEquals(info->GetSrcType(), srcType) &&
            StringUtils::caseInsensitiveEquals(info->GetEdgeType(), edgeType) &&
            StringUtils::caseInsensitiveEquals(info->GetDstType(), dstType)) {
            return info;
        }
    }
    throw RuntimeException("GraphAr graph '" + graph.graphInfoPath + "' has no edge type (" +
                           srcType + ")-[" + edgeType + "]->(" + dstType + ")");
}

int64_t getInt(const arrow::Array& array, int64_t i) {
    switch (array.type_id()) {
    case arrow::Type::INT64:
        return static_cast<const arrow::Int64Array&>(array).Value(i);
    case arrow::Type::INT32:
        return static_cast<const arrow::Int32Array&>(array).Value(i);
    case arrow::Type::UINT64:
        return static_cast<int64_t>(static_cast<const arrow::UInt64Array&>(array).Value(i));
    case arrow::Type::UINT32:
        return static_cast<const arrow::UInt32Array&>(array).Value(i);
    default:
        throw RuntimeException("Unexpected GraphAr index column type " + array.type()->ToString());
    }
}

int64_t ceilDiv(int64_t a, int64_t b) {
    return (a + b - 1) / b;
}

} // namespace

GraphArRelTable::GraphArRelTable(RelGroupCatalogEntry* relGroupEntry, table_id_t fromTableID,
    table_id_t toTableID, const StorageManager* storageManager, MemoryManager* memoryManager,
    main::ClientContext* context)
    : ColumnarRelTableBase{relGroupEntry, fromTableID, toTableID, storageManager, memoryManager} {
    graph = GraphArUtils::loadGraph(context, relGroupEntry->getStorage());
    edgeInfo = findEdgeInfo(*graph, lookupTableName(context, fromTableID), relGroupEntry->getName(),
        lookupTableName(context, toTableID));
    if (!edgeInfo->HasAdjacentListType(graphar::AdjListType::ordered_by_source)) {
        throw RuntimeException("GraphAr edge type '" + edgeInfo->GetEdgeType() +
                               "' has no ordered_by_source (CSR) adjacency list; only ordered "
                               "adjacency lists are supported");
    }
    hasBwd = edgeInfo->HasAdjacentListType(graphar::AdjListType::ordered_by_dest);
    if (!hasBwd && relGroupEntry->getStorageDirection() != ExtendDirection::FWD) {
        throw RuntimeException("GraphAr edge type '" + edgeInfo->GetEdgeType() +
                               "' has no ordered_by_dest adjacency list, so it can only be "
                               "attached with storage_direction = 'fwd'");
    }
    if (edgeInfo->GetChunkSize() <= 0 || edgeInfo->GetSrcChunkSize() <= 0 ||
        edgeInfo->GetDstChunkSize() <= 0) {
        throw RuntimeException(
            "GraphAr edge type '" + edgeInfo->GetEdgeType() + "' has an invalid chunk size");
    }
    for (auto i = 0u; i < relGroupEntry->getNumProperties(); ++i) {
        const auto& prop = relGroupEntry->getProperty(i);
        if (prop.getType().getLogicalTypeID() == LogicalTypeID::INTERNAL_ID) {
            continue; // _ID: synthesized from the CSR row
        }
        if (!edgeInfo->HasProperty(prop.getName())) {
            throw RuntimeException("GraphAr edge type '" + edgeInfo->GetEdgeType() +
                                   "' has no property '" + prop.getName() + "'");
        }
        auto garType = GraphArUtils::unwrap(edgeInfo->GetPropertyType(prop.getName()),
            "resolving property type");
        auto expected = GraphArUtils::toLogicalType(*garType);
        if (expected != prop.getType()) {
            throw RuntimeException("GraphAr property '" + edgeInfo->GetEdgeType() + "." +
                                   prop.getName() + "' has type " + expected.toString() +
                                   " but rel table '" + relGroupEntry->getName() + "' declares " +
                                   prop.getType().toString());
        }
    }
}

std::unique_ptr<GraphArCSR> GraphArRelTable::loadCSR(graphar::AdjListType type) const {
    auto csr = std::make_unique<GraphArCSR>();
    csr->adjListType = type;
    csr->vertexChunkSize = type == graphar::AdjListType::ordered_by_source ?
                               edgeInfo->GetSrcChunkSize() :
                               edgeInfo->GetDstChunkSize();
    const auto numVertices = graph->readCount(
        GraphArUtils::unwrap(edgeInfo->GetVerticesNumFilePath(type), "resolving vertex count"));
    const auto numChunks = ceilDiv(numVertices, csr->vertexChunkSize);
    const auto fileType = edgeInfo->GetAdjacentList(type)->GetFileType();
    csr->indptr.assign(numVertices + 1, 0);
    csr->chunkBase.assign(numChunks + 1, 0);
    offset_t base = 0;
    for (int64_t chunk = 0; chunk < numChunks; ++chunk) {
        csr->chunkBase[chunk] = base;
        const auto firstVertex = chunk * csr->vertexChunkSize;
        const auto numInChunk = std::min(csr->vertexChunkSize, numVertices - firstVertex);
        auto path = GraphArUtils::unwrap(edgeInfo->GetAdjListOffsetFilePath(chunk, type),
            "resolving offset chunk path");
        auto table = graph->readTable(path, fileType, {});
        if (table->num_columns() < 1) {
            throw RuntimeException("GraphAr offset chunk '" + graph->prefix + path + "' is empty");
        }
        // Offsets are local to the vertex chunk. Writers emit either numInChunk + 1 or
        // chunk_size + 1 entries for the last chunk; only the first numInChunk + 1 matter.
        auto offsets = GraphArUtils::combine(table->column(0));
        if (offsets->length() < numInChunk + 1) {
            throw RuntimeException("GraphAr offset chunk '" + graph->prefix + path + "' has " +
                                   std::to_string(offsets->length()) + " entries, expected " +
                                   std::to_string(numInChunk + 1));
        }
        const auto first = getInt(*offsets, 0);
        for (int64_t k = 0; k <= numInChunk; ++k) {
            csr->indptr[firstVertex + k] = base + (getInt(*offsets, k) - first);
        }
        base = csr->indptr[firstVertex + numInChunk];
    }
    csr->chunkBase[numChunks] = base;
    csr->indptr[numVertices] = base;
    return csr;
}

const GraphArCSR* GraphArRelTable::getCSR(RelDataDirection direction) const {
    std::lock_guard lock{csrMutex};
    if (direction == RelDataDirection::FWD) {
        if (!fwdCSR) {
            fwdCSR = loadCSR(graphar::AdjListType::ordered_by_source);
        }
        return fwdCSR.get();
    }
    if (!hasBwd) {
        return nullptr;
    }
    if (!bwdCSR) {
        bwdCSR = loadCSR(graphar::AdjListType::ordered_by_dest);
    }
    return bwdCSR.get();
}

std::vector<offset_t> GraphArRelTable::readNeighborColumn(const GraphArCSR& csr,
    const std::string& column) const {
    std::vector<offset_t> result;
    result.reserve(csr.indptr.back());
    const auto fileType = edgeInfo->GetAdjacentList(csr.adjListType)->GetFileType();
    const auto edgeChunkSize = edgeInfo->GetChunkSize();
    for (size_t chunk = 0; chunk + 1 < csr.chunkBase.size(); ++chunk) {
        const auto numEdges = static_cast<int64_t>(csr.chunkBase[chunk + 1] - csr.chunkBase[chunk]);
        for (int64_t edgeChunk = 0; edgeChunk < ceilDiv(numEdges, edgeChunkSize); ++edgeChunk) {
            auto path = GraphArUtils::unwrap(
                edgeInfo->GetAdjListFilePath(chunk, edgeChunk, csr.adjListType),
                "resolving adjacency list chunk path");
            auto array = GraphArUtils::combine(
                graph->readTable(path, fileType, {column})->GetColumnByName(column));
            for (int64_t i = 0; i < array->length(); ++i) {
                result.push_back(getInt(*array, i));
            }
        }
    }
    if (result.size() != csr.indptr.back()) {
        throw RuntimeException("GraphAr edge type '" + edgeInfo->GetEdgeType() + "' has " +
                               std::to_string(result.size()) +
                               " adjacency entries but offsets "
                               "describe " +
                               std::to_string(csr.indptr.back()));
    }
    return result;
}

const std::vector<offset_t>& GraphArRelTable::getBwdToFwdRow() const {
    const auto* fwd = getCSR(RelDataDirection::FWD);
    const auto* bwd = getCSR(RelDataDirection::BWD);
    std::lock_guard lock{csrMutex};
    if (bwdToFwdRowLoaded) {
        return bwdToFwdRow;
    }
    // Both lists hold the same multiset of (src, dst) pairs. Sorting the rows of each list
    // by (src, dst, row) pairs every BWD row with a FWD row of the same edge; parallel
    // edges are matched in list order.
    auto sortedRows = [](const GraphArCSR& csr, const std::vector<offset_t>& nbr, bool isFwd) {
        const auto numEdges = csr.indptr.back();
        std::vector<offset_t> bound(numEdges);
        for (size_t v = 0; v + 1 < csr.indptr.size(); ++v) {
            for (auto row = csr.indptr[v]; row < csr.indptr[v + 1]; ++row) {
                bound[row] = v;
            }
        }
        std::vector<offset_t> rows(numEdges);
        std::iota(rows.begin(), rows.end(), 0);
        auto key = [&](offset_t row) {
            return isFwd ? std::make_pair(bound[row], nbr[row]) :
                           std::make_pair(nbr[row], bound[row]);
        };
        std::stable_sort(rows.begin(), rows.end(),
            [&](offset_t a, offset_t b) { return key(a) < key(b); });
        return rows;
    };
    auto fwdRows = sortedRows(*fwd, readNeighborColumn(*fwd, GraphArConstants::DST_INDEX_COL),
        true /* isFwd */);
    auto bwdRows = sortedRows(*bwd, readNeighborColumn(*bwd, GraphArConstants::SRC_INDEX_COL),
        false /* isFwd */);
    if (fwdRows.size() != bwdRows.size()) {
        throw RuntimeException("GraphAr edge type '" + edgeInfo->GetEdgeType() +
                               "' has different edge counts in its ordered_by_source and "
                               "ordered_by_dest adjacency lists");
    }
    bwdToFwdRow.assign(bwdRows.size(), 0);
    for (size_t i = 0; i < bwdRows.size(); ++i) {
        bwdToFwdRow[bwdRows[i]] = fwdRows[i];
    }
    bwdToFwdRowLoaded = true;
    return bwdToFwdRow;
}

void GraphArRelTable::initScanState(Transaction*, TableScanState& scanState,
    bool resetCachedBoundNodeSelVec) const {
    auto& relScanState = scanState.cast<RelTableScanState>();
    relScanState.source = TableScanSource::COMMITTED;
    relScanState.nodeGroup = nullptr;
    relScanState.nodeGroupIdx = INVALID_NODE_GROUP_IDX;
    if (resetCachedBoundNodeSelVec) {
        const auto& boundSel = relScanState.nodeIDVector->state->getSelVector();
        if (boundSel.isUnfiltered()) {
            relScanState.cachedBoundNodeSelVector.setToUnfiltered();
        } else {
            relScanState.cachedBoundNodeSelVector.setToFiltered();
            memcpy(relScanState.cachedBoundNodeSelVector.getMutableBuffer().data(),
                boundSel.getSelectedPositions().data(), boundSel.getSelSize() * sizeof(sel_t));
        }
        relScanState.cachedBoundNodeSelVector.setSelSize(boundSel.getSelSize());
    }
    auto* state = dynamic_cast<GraphArRelTableScanState*>(&scanState);
    if (!state) {
        throw RuntimeException("GraphAr rel tables cannot be scanned together with rel tables "
                               "of another external storage format in one pattern");
    }
    if (resetCachedBoundNodeSelVec) {
        state->allBoundNodePositions.clear();
    }
    if (state->scannedTable != this || state->scannedDirection != state->direction) {
        state->resetChunkCache();
        state->scannedTable = this;
        state->scannedDirection = state->direction;
    }
    if (state->direction == RelDataDirection::BWD && !hasBwd) {
        throw RuntimeException("GraphAr edge type '" + edgeInfo->GetEdgeType() +
                               "' has no ordered_by_dest adjacency list");
    }
    state->boundPositions.clear();
    const auto& selVector = state->cachedBoundNodeSelVector;
    for (auto i = 0u; i < selVector.getSelSize(); ++i) {
        state->boundPositions.push_back(selVector[i]);
    }
    state->nextBound = 0;
    state->activeBoundPos = INVALID_SEL;
    state->activeBoundOffset = INVALID_OFFSET;
    state->rowCursor = 0;
    state->rowEnd = 0;
}

void GraphArRelTable::loadEdgeChunk(GraphArRelTableScanState& state, const GraphArCSR& csr,
    int64_t vertexChunk, int64_t edgeChunk) const {
    const auto type = csr.adjListType;
    const auto fileType = edgeInfo->GetAdjacentList(type)->GetFileType();
    const auto isFwd = type == graphar::AdjListType::ordered_by_source;
    const std::string nbrName =
        isFwd ? GraphArConstants::DST_INDEX_COL : GraphArConstants::SRC_INDEX_COL;
    const auto numEdgesInVertexChunk =
        static_cast<int64_t>(csr.chunkBase[vertexChunk + 1] - csr.chunkBase[vertexChunk]);
    const auto expectedRows = std::min(edgeInfo->GetChunkSize(),
        numEdgesInVertexChunk - edgeChunk * edgeInfo->GetChunkSize());

    auto path = GraphArUtils::unwrap(edgeInfo->GetAdjListFilePath(vertexChunk, edgeChunk, type),
        "resolving adjacency list chunk path");
    auto adj = graph->readTable(path, fileType, {nbrName});
    auto nbrColumn = adj->GetColumnByName(nbrName);
    if (!nbrColumn || adj->num_rows() < expectedRows) {
        throw RuntimeException("GraphAr adjacency list chunk '" + graph->prefix + path +
                               "' is missing column " + nbrName + " or rows");
    }
    state.nbrColumn = GraphArUtils::combine(nbrColumn);

    state.propertyColumns.assign(state.outputVectors.size(), nullptr);
    std::map<std::shared_ptr<graphar::PropertyGroup>, std::vector<std::pair<size_t, std::string>>>
        byGroup;
    std::vector<const LogicalType*> types(state.outputVectors.size(), nullptr);
    for (size_t outCol = 0; outCol < state.outputVectors.size(); ++outCol) {
        const auto columnID = state.columnIDs[outCol];
        if (columnID == INVALID_COLUMN_ID || columnID == ROW_IDX_COLUMN_ID ||
            columnID == NBR_ID_COLUMN_ID || columnID == REL_ID_COLUMN_ID) {
            continue;
        }
        for (auto i = 0u; i < relGroupEntry->getNumProperties(); ++i) {
            if (relGroupEntry->getColumnID(i) != columnID) {
                continue;
            }
            const auto& property = relGroupEntry->getProperty(i);
            byGroup[edgeInfo->GetPropertyGroup(property.getName())].emplace_back(outCol,
                property.getName());
            types[outCol] = &property.getType();
            break;
        }
    }
    for (auto& [group, cols] : byGroup) {
        std::vector<std::string> names;
        for (auto& [_, name] : cols) {
            names.push_back(name);
        }
        auto propPath =
            GraphArUtils::unwrap(edgeInfo->GetPropertyFilePath(group, type, vertexChunk, edgeChunk),
                "resolving edge property chunk path");
        auto table = graph->readTable(propPath, group->GetFileType(), names);
        if (table->num_rows() < expectedRows) {
            throw RuntimeException(
                "GraphAr edge property chunk '" + graph->prefix + propPath + "' has too few rows");
        }
        for (auto& [outCol, name] : cols) {
            auto column = table->GetColumnByName(name);
            if (!column) {
                throw RuntimeException("GraphAr edge property chunk '" + graph->prefix + propPath +
                                       "' has no column " + name);
            }
            state.propertyColumns[outCol] =
                GraphArUtils::conform(GraphArUtils::combine(column), *types[outCol]);
        }
    }
    state.cachedVertexChunk = vertexChunk;
    state.cachedEdgeChunk = edgeChunk;
    state.cachedFirstRow = csr.chunkBase[vertexChunk] + edgeChunk * edgeInfo->GetChunkSize();
}

bool GraphArRelTable::scanInternal(Transaction*, TableScanState& scanState) {
    auto& state = dynamic_cast_checked<GraphArRelTableScanState&>(scanState);
    state.resetOutVectors();
    const auto* csr = getCSR(state.direction);
    const auto isFwd = state.direction == RelDataDirection::FWD;
    const auto edgeChunkSize = static_cast<offset_t>(edgeInfo->GetChunkSize());
    while (true) {
        if (state.rowCursor >= state.rowEnd) {
            if (state.nextBound >= state.boundPositions.size()) {
                state.outState->getSelVectorUnsafe().setToFiltered(0);
                return false;
            }
            const auto pos = state.boundPositions[state.nextBound++];
            const auto offset = state.nodeIDVector->getValue<nodeID_t>(pos).offset;
            if (!csr || offset + 1 >= csr->indptr.size()) {
                continue;
            }
            state.activeBoundPos = pos;
            state.activeBoundOffset = offset;
            state.rowCursor = csr->indptr[offset];
            state.rowEnd = csr->indptr[offset + 1];
            continue;
        }
        const auto vertexChunk =
            static_cast<int64_t>(state.activeBoundOffset / csr->vertexChunkSize);
        const auto localRow = state.rowCursor - csr->chunkBase[vertexChunk];
        const auto edgeChunk = static_cast<int64_t>(localRow / edgeChunkSize);
        const auto inChunk = static_cast<int64_t>(localRow % edgeChunkSize);
        const auto numRows = std::min<offset_t>(
            {state.rowEnd - state.rowCursor, DEFAULT_VECTOR_CAPACITY, edgeChunkSize - inChunk});
        if (state.cachedVertexChunk != vertexChunk || state.cachedEdgeChunk != edgeChunk) {
            loadEdgeChunk(state, *csr, vertexChunk, edgeChunk);
        }
        state.outState->getSelVectorUnsafe().setToUnfiltered(numRows);
        const auto nbrTableID = isFwd ? getToNodeTableID() : getFromNodeTableID();
        for (size_t outCol = 0; outCol < state.outputVectors.size(); ++outCol) {
            auto* vector = state.outputVectors[outCol];
            if (!vector || outCol >= state.columnIDs.size()) {
                continue;
            }
            const auto columnID = state.columnIDs[outCol];
            if (columnID == NBR_ID_COLUMN_ID) {
                for (offset_t k = 0; k < numRows; ++k) {
                    vector->setValue<internalID_t>(k,
                        internalID_t{static_cast<offset_t>(getInt(*state.nbrColumn, inChunk + k)),
                            nbrTableID});
                }
            } else if (columnID == REL_ID_COLUMN_ID) {
                const auto* bwdToFwd = isFwd ? nullptr : &getBwdToFwdRow();
                for (offset_t k = 0; k < numRows; ++k) {
                    const auto row = state.rowCursor + k;
                    vector->setValue<internalID_t>(k,
                        internalID_t{isFwd ? row : (*bwdToFwd)[row], getTableID()});
                }
            } else if (columnID == INVALID_COLUMN_ID || columnID == ROW_IDX_COLUMN_ID) {
                continue;
            } else if (state.propertyColumns[outCol]) {
                GraphArUtils::copyToVector(state.propertyColumns[outCol], inChunk,
                    static_cast<int64_t>(numRows), *vector);
            } else {
                for (offset_t k = 0; k < numRows; ++k) {
                    vector->setNull(k, true);
                }
            }
        }
        state.rowCursor += numRows;
        state.setNodeIDVectorToFlat(state.activeBoundPos);
        return true;
    }
}

row_idx_t GraphArRelTable::getTotalRowCount(const Transaction*) const {
    return getCSR(RelDataDirection::FWD)->indptr.back();
}

row_idx_t GraphArRelTable::getActiveBoundNodeCount(const Transaction*,
    RelDataDirection direction) const {
    const auto* csr = getCSR(direction);
    if (!csr) {
        return 0;
    }
    row_idx_t result = 0;
    for (size_t v = 0; v + 1 < csr->indptr.size(); ++v) {
        result += csr->indptr[v + 1] > csr->indptr[v];
    }
    return result;
}

std::vector<std::pair<offset_t, row_idx_t>> GraphArRelTable::getAllDegreeEntries(const Transaction*,
    RelDataDirection direction) const {
    std::vector<std::pair<offset_t, row_idx_t>> result;
    const auto* csr = getCSR(direction);
    if (!csr) {
        return result;
    }
    for (size_t v = 0; v + 1 < csr->indptr.size(); ++v) {
        if (csr->indptr[v + 1] > csr->indptr[v]) {
            result.emplace_back(v, csr->indptr[v + 1] - csr->indptr[v]);
        }
    }
    return result;
}

row_idx_t GraphArRelTable::getDegreeForOffsetInternal(const Transaction*,
    RelDataDirection direction, offset_t nodeOffset) const {
    const auto* csr = getCSR(direction);
    if (!csr || nodeOffset + 1 >= csr->indptr.size()) {
        return 0;
    }
    return csr->indptr[nodeOffset + 1] - csr->indptr[nodeOffset];
}

std::vector<std::pair<offset_t, row_idx_t>> GraphArRelTable::getTopKDegreeEntries(
    const Transaction* transaction, RelDataDirection direction, idx_t k) const {
    auto entries = getAllDegreeEntries(transaction, direction);
    auto better = [](const std::pair<offset_t, row_idx_t>& a,
                      const std::pair<offset_t, row_idx_t>& b) {
        return a.second > b.second || (a.second == b.second && a.first < b.first);
    };
    if (entries.size() > k) {
        std::partial_sort(entries.begin(), entries.begin() + k, entries.end(), better);
        entries.resize(k);
    } else {
        std::sort(entries.begin(), entries.end(), better);
    }
    return entries;
}

} // namespace graphar_extension
} // namespace lbug
