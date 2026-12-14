#pragma once

#include <atomic>
#include <memory>
#include <mutex>
#include <vector>

#include "catalog/catalog_entry/rel_group_catalog_entry.h"
#include "graphar/types.h"
#include "graphar_utils.h"
#include "storage/table/columnar_rel_table_base.h"

namespace lbug {
namespace graphar_extension {

class GraphArRelTable;

// One adjacency direction of a GraphAr edge type, materialized as a global CSR row pointer
// (the per-vertex-chunk local offsets of GraphAr stitched together).
struct GraphArCSR {
    graphar::AdjListType adjListType;
    int64_t vertexChunkSize = 0;             // src chunk size (FWD) or dst chunk size (BWD)
    std::vector<common::offset_t> indptr;    // numVertices + 1 entries
    std::vector<common::offset_t> chunkBase; // global row of the first edge of each vertex chunk
};

// Scan state of a GraphAr rel table. Bound nodes are served one at a time in selection
// order (repeated offsets simply repeat their edges); each scan call emits a contiguous run
// of one bound node's edges that lies within a single GraphAr edge chunk.
struct GraphArRelTableScanState final : storage::ColumnarRelTableScanState {
    const GraphArRelTable* scannedTable = nullptr;
    common::RelDataDirection scannedDirection = common::RelDataDirection::FWD;

    std::vector<common::sel_t> boundPositions;
    size_t nextBound = 0;
    common::sel_t activeBoundPos = common::INVALID_SEL;
    common::offset_t activeBoundOffset = common::INVALID_OFFSET;
    common::offset_t rowCursor = 0; // global CSR row
    common::offset_t rowEnd = 0;

    // Cached GraphAr edge chunk (vertex chunk, edge chunk) of the current direction.
    int64_t cachedVertexChunk = -1;
    int64_t cachedEdgeChunk = -1;
    common::offset_t cachedFirstRow = 0; // global row of the chunk's first edge
    std::shared_ptr<arrow::Array> nbrColumn;
    // One entry per output vector (property columns only, nullptr otherwise).
    std::vector<std::shared_ptr<arrow::Array>> propertyColumns;

    GraphArRelTableScanState(storage::MemoryManager& mm, common::ValueVector* nodeIDVector,
        std::vector<common::ValueVector*> outputVectors,
        std::shared_ptr<common::DataChunkState> outChunkState)
        : storage::ColumnarRelTableScanState{mm, nodeIDVector, std::move(outputVectors),
              std::move(outChunkState)} {}

    void resetChunkCache() {
        cachedVertexChunk = -1;
        cachedEdgeChunk = -1;
        nbrColumn = nullptr;
        propertyColumns.clear();
    }
};

// Read-only rel table backed by one GraphAr edge type (src, edge, dst). The `storage`
// option is the GraphAr graph YAML; src/dst types are the FROM/TO node table names and the
// edge type is the rel table name. FWD extends use the `ordered_by_source` adjacency list
// (required), BWD extends the `ordered_by_dest` one (required unless the table is created
// with storage_direction = 'fwd').
class GraphArRelTable final : public storage::ColumnarRelTableBase {
public:
    GraphArRelTable(catalog::RelGroupCatalogEntry* relGroupEntry, common::table_id_t fromTableID,
        common::table_id_t toTableID, const storage::StorageManager* storageManager,
        storage::MemoryManager* memoryManager, main::ClientContext* context);

    void initScanState(transaction::Transaction* transaction, storage::TableScanState& scanState,
        bool resetCachedBoundNodeSelVec = true) const override;
    bool scanInternal(transaction::Transaction* transaction,
        storage::TableScanState& scanState) override;

protected:
    std::string getColumnarFormatName() const override { return GraphArConstants::FORMAT_NAME; }
    common::row_idx_t getTotalRowCount(const transaction::Transaction* transaction) const override;
    common::row_idx_t getActiveBoundNodeCount(const transaction::Transaction* transaction,
        common::RelDataDirection direction) const override;
    std::vector<std::pair<common::offset_t, common::row_idx_t>> getAllDegreeEntries(
        const transaction::Transaction* transaction,
        common::RelDataDirection direction) const override;
    common::row_idx_t getDegreeForOffsetInternal(const transaction::Transaction* transaction,
        common::RelDataDirection direction, common::offset_t nodeOffset) const override;
    std::vector<std::pair<common::offset_t, common::row_idx_t>> getTopKDegreeEntries(
        const transaction::Transaction* transaction, common::RelDataDirection direction,
        common::idx_t k) const override;

private:
    std::shared_ptr<const GraphArGraph> graph;
    std::shared_ptr<graphar::EdgeInfo> edgeInfo;
    bool hasBwd;

    mutable std::mutex csrMutex;
    mutable std::unique_ptr<GraphArCSR> fwdCSR;
    mutable std::unique_ptr<GraphArCSR> bwdCSR;
    // Rel IDs are positions in the ordered_by_source list; BWD rows are mapped there lazily
    // (only when a BWD scan asks for rel IDs).
    mutable std::vector<common::offset_t> bwdToFwdRow;
    mutable bool bwdToFwdRowLoaded = false;

    // Returns nullptr when the direction is not stored.
    const GraphArCSR* getCSR(common::RelDataDirection direction) const;
    std::unique_ptr<GraphArCSR> loadCSR(graphar::AdjListType type) const;
    std::vector<common::offset_t> readNeighborColumn(const GraphArCSR& csr,
        const std::string& column) const;
    const std::vector<common::offset_t>& getBwdToFwdRow() const;
    void loadEdgeChunk(GraphArRelTableScanState& state, const GraphArCSR& csr, int64_t vertexChunk,
        int64_t edgeChunk) const;
};

} // namespace graphar_extension
} // namespace lbug
