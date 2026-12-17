#include "graphar_extension.h"

#include "graphar_functions.h"
#include "graphar_node_table.h"
#include "graphar_rel_table.h"
#include "main/client_context.h"
#include "main/database.h"
#include "storage/table/external_table_hooks.h"

namespace lbug {
namespace graphar_extension {

void GraphArExtension::load(main::ClientContext* context) {
    auto& db = *context->getDatabase();
    extension::ExtensionUtils::addStandaloneTableFunc<GraphArAttachFunction>(db);
    extension::ExtensionUtils::addStandaloneTableFunc<GraphArExportFunction>(db);
    extension::ExtensionUtils::addStandaloneTableFunc<GraphArExportFinalizeFunction>(db);
    extension::ExtensionUtils::addExportFunc<GraphArCopyToFunction>(db);

    // GraphAr-backed table storage: CREATE NODE/REL TABLE ... WITH (format = 'graphar',
    // storage = '<graph.yml>').
    storage::ColumnarTableHooks hooks;
    hooks.formatName = GraphArConstants::FORMAT_NAME;
    hooks.createNodeTable = [](const storage::StorageManager* storageManager,
                                const catalog::NodeTableCatalogEntry* nodeTableEntry,
                                storage::MemoryManager* memoryManager, main::ClientContext* ctx) {
        return std::make_unique<GraphArNodeTable>(storageManager, nodeTableEntry, memoryManager,
            ctx);
    };
    hooks.createRelTable = [](catalog::RelGroupCatalogEntry* relGroupEntry,
                               common::table_id_t fromTableID, common::table_id_t toTableID,
                               const storage::StorageManager* storageManager,
                               storage::MemoryManager* memoryManager, main::ClientContext* ctx) {
        return std::make_unique<GraphArRelTable>(relGroupEntry, fromTableID, toTableID,
            storageManager, memoryManager, ctx);
    };
    hooks.createNodeScanState = [](storage::NodeTable*, common::ValueVector* nodeIDVector,
                                    const std::vector<common::ValueVector*>& outVectors,
                                    std::shared_ptr<common::DataChunkState> outChunkState,
                                    storage::MemoryManager* memoryManager) {
        return std::make_unique<GraphArNodeTableScanState>(*memoryManager, nodeIDVector, outVectors,
            std::move(outChunkState));
    };
    hooks.getNumScanMorsels = [](const transaction::Transaction* transaction,
                                  storage::NodeTable* table) {
        return table->ptrCast<GraphArNodeTable>()->getNumScanMorsels(transaction);
    };
    hooks.createRelScanState = [](storage::RelTable*, common::ValueVector* boundNodeIDVector,
                                   const std::vector<common::ValueVector*>& outVectors,
                                   std::shared_ptr<common::DataChunkState> outChunkState,
                                   storage::MemoryManager* memoryManager) {
        return std::make_unique<GraphArRelTableScanState>(*memoryManager, boundNodeIDVector,
            outVectors, std::move(outChunkState));
    };
    // GraphAr scan states extend ColumnarRelTableScanState, so a multi-rel scan over
    // GraphAr tables can share one state with native/Arrow/icebug-disk rel tables.
    hooks.supportsMixedColumnarScan = true;
    storage::ColumnarTableHookRegistry::registerHooks(GraphArConstants::FORMAT_NAME,
        std::move(hooks));

    // GraphAr v2 (snapshots, read-write): ATTACH '<dir>' AS g (DBTYPE graphar).
    registerGraphArV2Storage(context);
}

} // namespace graphar_extension
} // namespace lbug

// Entry points looked up by Ladybug's ExtensionLibLoader (dlsym "init" /
// "name") when a user runs: LOAD EXTENSION '<path-to-libgraphar.lbug_extension>';
#if defined(_WIN32)
#define INIT_EXPORT __declspec(dllexport)
#else
#define INIT_EXPORT __attribute__((visibility("default")))
#endif

extern "C" {

INIT_EXPORT void init(lbug::main::ClientContext* context) {
    lbug::graphar_extension::GraphArExtension::load(context);
}

INIT_EXPORT const char* name() {
    return lbug::graphar_extension::GraphArExtension::EXTENSION_NAME;
}

} // extern "C"
