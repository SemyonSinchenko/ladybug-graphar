#pragma once

#include <atomic>
#include <memory>
#include <mutex>
#include <vector>

#include "catalog/catalog_entry/node_table_catalog_entry.h"
#include "graphar_utils.h"
#include "storage/table/columnar_node_table_base.h"

namespace lbug {
namespace graphar_extension {

// Scan state of a GraphAr vertex table. A morsel is one GraphAr vertex chunk: the
// property-group files of that chunk are read (projected to the requested properties)
// once, then handed out in vector-sized slices.
struct GraphArNodeTableScanState final : storage::ColumnarNodeTableScanState {
    int64_t chunkIdx = -1;
    common::offset_t chunkStart = 0;
    uint64_t chunkRows = 0;
    uint64_t cursor = 0;
    bool chunkLoaded = false;
    // One entry per output vector; nullptr means "fill with NULL" (property absent from
    // the GraphAr vertex type, or not a property column).
    std::vector<std::shared_ptr<arrow::Array>> columns;

    GraphArNodeTableScanState(storage::MemoryManager& mm, common::ValueVector* nodeIDVector,
        std::vector<common::ValueVector*> outputVectors,
        std::shared_ptr<common::DataChunkState> outChunkState)
        : storage::ColumnarNodeTableScanState{mm, nodeIDVector, std::move(outputVectors),
              std::move(outChunkState)} {}
};

struct GraphArNodeTableScanSharedState final : storage::ColumnarNodeTableScanSharedState {
    void reset(int64_t numChunks) {
        std::lock_guard lock{mtx};
        nextChunk = 0;
        totalChunks = numChunks;
    }
    bool nextMorsel(int64_t& chunkIdx) {
        std::lock_guard lock{mtx};
        if (nextChunk >= totalChunks) {
            return false;
        }
        chunkIdx = nextChunk++;
        return true;
    }
    bool getNextMorsel(storage::ColumnarNodeTableScanState*) override { return false; }

private:
    std::mutex mtx;
    int64_t nextChunk = 0;
    int64_t totalChunks = 0;
};

// Read-only node table backed by one GraphAr vertex type. The `storage` option of the
// table is the GraphAr graph YAML; the vertex type is the table name. Node offsets are
// GraphAr vertex indices (row positions), so no id mapping is needed.
class GraphArNodeTable final : public storage::ColumnarNodeTableBase {
public:
    GraphArNodeTable(const storage::StorageManager* storageManager,
        const catalog::NodeTableCatalogEntry* nodeTableEntry, storage::MemoryManager* memoryManager,
        main::ClientContext* context);

    void initializeScanCoordination(const transaction::Transaction* transaction) override;
    void initScanState(transaction::Transaction* transaction, storage::TableScanState& scanState,
        bool resetCachedBoundNodeSelVec = true) const override;
    bool scanInternal(transaction::Transaction* transaction,
        storage::TableScanState& scanState) override;

    bool isVisible(const transaction::Transaction* transaction,
        common::offset_t offset) const override;
    bool isVisibleNoLock(const transaction::Transaction* transaction,
        common::offset_t offset) const override;
    bool lookupPK(const transaction::Transaction* transaction, common::ValueVector* keyVector,
        uint64_t vectorPos, common::offset_t& result) const override;

    common::node_group_idx_t getNumScanMorsels(const transaction::Transaction* transaction) const {
        return getNumBatches(transaction);
    }

protected:
    std::string getColumnarFormatName() const override { return GraphArConstants::FORMAT_NAME; }
    common::node_group_idx_t getNumBatches(
        const transaction::Transaction* transaction) const override;
    common::row_idx_t getTotalRowCount(const transaction::Transaction* transaction) const override;

private:
    std::shared_ptr<const GraphArGraph> graph;
    std::shared_ptr<graphar::VertexInfo> vertexInfo;
    int64_t chunkSize;
    common::row_idx_t numVertices;

    void loadChunk(GraphArNodeTableScanState& state) const;
};

} // namespace graphar_extension
} // namespace lbug
