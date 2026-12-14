#include "binder/binder.h"
#include "function/table/bind_data.h"
#include "function/table/bind_input.h"
#include "function/table/simple_table_function.h"
#include "function/table/table_function.h"
#include "graphar/graph_info.h"
#include "graphar/types.h"
#include "graphar_functions.h"
#include "graphar_utils.h"
#include "main/client_context.h"
#include <format>

using namespace lbug::common;
using namespace lbug::function;

namespace lbug {
namespace graphar_extension {

namespace {

struct GraphArAttachBindData final : TableFuncBindData {
    std::shared_ptr<const GraphArGraph> graph;

    explicit GraphArAttachBindData(std::shared_ptr<const GraphArGraph> graph)
        : TableFuncBindData{binder::expression_vector{}, 0}, graph{std::move(graph)} {}

    std::unique_ptr<TableFuncBindData> copy() const override {
        return std::make_unique<GraphArAttachBindData>(*this);
    }
};

std::unique_ptr<TableFuncBindData> bindFunc(main::ClientContext* context,
    const TableFuncBindInput* input) {
    auto path = input->getValue(0).toString();
    return std::make_unique<GraphArAttachBindData>(GraphArUtils::loadGraph(context, path));
}

template<typename INFO>
std::string propertyDefinitions(const INFO& info, std::string& primaryKey) {
    std::string result;
    for (const auto& group : info.GetPropertyGroups()) {
        for (const auto& property : group->GetProperties()) {
            if (!result.empty()) {
                result += ", ";
            }
            result += GraphArUtils::quoteIdentifier(property.name) + " " +
                      GraphArUtils::toLogicalType(*property.type).toString();
            if (property.is_primary && primaryKey.empty()) {
                primaryKey = property.name;
            }
        }
    }
    return result;
}

// Expands into one CREATE NODE TABLE per vertex type and one CREATE REL TABLE per edge type,
// followed by a summary query that becomes the result of the CALL.
std::string attachQuery(main::ClientContext&, const TableFuncBindData& bindData) {
    const auto& graph = *bindData.constPtrCast<GraphArAttachBindData>()->graph;
    const auto storage = GraphArUtils::quoteString(graph.graphInfoPath);
    const auto format = GraphArUtils::quoteString(GraphArConstants::FORMAT_NAME);
    std::string query;
    std::vector<std::string> summary;
    for (const auto& vertex : graph.info->GetVertexInfos()) {
        std::string primaryKey;
        auto properties = propertyDefinitions(*vertex, primaryKey);
        if (primaryKey.empty()) {
            throw RuntimeException("GraphAr vertex type '" + vertex->GetType() +
                                   "' has no primary key property; Ladybug node tables need one");
        }
        query += std::format("CREATE NODE TABLE {} ({}, PRIMARY KEY ({})) WITH (storage = {}, "
                             "format = {});",
            GraphArUtils::quoteIdentifier(vertex->GetType()), properties,
            GraphArUtils::quoteIdentifier(primaryKey), storage, format);
        summary.push_back(
            std::format("['NODE', {}, {}]", GraphArUtils::quoteString(vertex->GetType()),
                GraphArUtils::quoteString(vertex->GetType())));
    }
    for (const auto& edge : graph.info->GetEdgeInfos()) {
        if (!edge->HasAdjacentListType(graphar::AdjListType::ordered_by_source)) {
            throw RuntimeException("GraphAr edge type '" + edge->GetEdgeType() +
                                   "' has no ordered_by_source adjacency list; only ordered "
                                   "(CSR) adjacency lists are supported");
        }
        std::string unused;
        auto properties = propertyDefinitions(*edge, unused);
        const auto direction =
            edge->HasAdjacentListType(graphar::AdjListType::ordered_by_dest) ? "both" : "fwd";
        query += std::format("CREATE REL TABLE {} (FROM {} TO {}{}{}) WITH (storage = {}, "
                             "format = {}, storage_direction = '{}');",
            GraphArUtils::quoteIdentifier(edge->GetEdgeType()),
            GraphArUtils::quoteIdentifier(edge->GetSrcType()),
            GraphArUtils::quoteIdentifier(edge->GetDstType()), properties.empty() ? "" : ", ",
            properties, storage, format, direction);
        summary.push_back(
            std::format("['REL', {}, {}]", GraphArUtils::quoteString(edge->GetEdgeType()),
                GraphArUtils::quoteString(
                    edge->GetSrcType() + "_" + edge->GetEdgeType() + "_" + edge->GetDstType())));
    }
    std::string list;
    for (const auto& row : summary) {
        list += (list.empty() ? "" : ", ") + row;
    }
    query += "UNWIND [" + list +
             "] AS row RETURN row[1] AS kind, row[2] AS lbug_table, row[3] AS graphar_type;";
    return query;
}

} // namespace

function_set GraphArAttachFunction::getFunctionSet() {
    function_set functionSet;
    auto func = std::make_unique<TableFunction>(name, std::vector{LogicalTypeID::STRING});
    func->bindFunc = bindFunc;
    func->tableFunc = TableFunction::emptyTableFunc;
    func->initSharedStateFunc = SimpleTableFunc::initSharedState;
    func->initLocalStateFunc = TableFunction::initEmptyLocalState;
    func->rewriteFunc = attachQuery;
    func->canParallelFunc = [] { return false; };
    functionSet.push_back(std::move(func));
    return functionSet;
}

} // namespace graphar_extension
} // namespace lbug
