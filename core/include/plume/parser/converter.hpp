#pragma once

#include "plume/common/result.hpp"
#include "plume/execution/operators/aggregate.hpp"
#include "plume/execution/operators/join.hpp"
#include "plume/plan/config.hpp"
#include "plume/plan/logical_plan.hpp"
#include "plume/plan/physical_plan.hpp"

#include <cstdint>
#include <map>
#include <memory>
#include <string>
#include <vector>

namespace duckdb {
class Connection;
class LogicalOperator;
class LogicalGet;
class LogicalAggregate;
class LogicalMaterializedCTE;
class LogicalComparisonJoin;
class LogicalColumnDataGet;
class LogicalEmptyResult;
class LogicalCrossProduct;
class LogicalFilter;
class LogicalLimit;
class LogicalOrder;
class LogicalTopN;
class LogicalDistinct;
class LogicalWindow;
class LogicalSetOperation;
} // namespace duckdb

namespace plume::parser {

using plan::NodeId;

// Converts a bound + optimized DuckDB logical plan into a Plume `LogicalPlan`.
class Converter {
public:
    Converter(duckdb::Connection &con, plan::PlannerConfig cfg) : con_(con), cfg_(cfg) {}

    Result<plan::LogicalPlan> Convert(duckdb::LogicalOperator &root);

private:
    Schema SchemaOf(NodeId node) const { return plan_[node].OutputSchema(); }
    uint32_t WidthOf(NodeId node) const { return static_cast<uint32_t>(plan_[node].columns.size()); }
    
    // Appends a computed column to `node`'s output; returns the new node and the column's position.
    Result<std::pair<NodeId, uint32_t>> AppendColumn(NodeId node, expr::ExprNode value);
    Result<NodeId> AddAggregate(NodeId input, std::vector<expr::ExprNode> groups,
                                std::vector<exec::AggregateSpec> aggs);
    Result<NodeId> AddDistinct(NodeId node, std::optional<uint64_t> estimated_rows);

    Result<NodeId> BuildProjection(duckdb::LogicalOperator &op);
    Result<NodeId> BuildFilter(duckdb::LogicalFilter &filter);
    Result<NodeId> BuildAggregate(duckdb::LogicalAggregate &agg);
    Result<NodeId> BuildGroupingSets(NodeId prev, std::vector<expr::ExprNode> groups,
                                     std::vector<exec::AggregateSpec> aggs, duckdb::LogicalAggregate &agg);
    Result<NodeId> BuildWindow(duckdb::LogicalWindow &window);
    Result<NodeId> BuildLimit(duckdb::LogicalLimit &limit);
    Result<NodeId> BuildOrder(duckdb::LogicalOrder &order);
    Result<NodeId> BuildTopN(duckdb::LogicalTopN &top);
    Result<NodeId> BuildDistinct(duckdb::LogicalDistinct &distinct);

    // A scan of `source`; scans of the same source share its descriptor.
    std::shared_ptr<plan::ScanSource> NewScan(std::shared_ptr<catalog::DataSource> source);

    Result<NodeId> BuildGet(duckdb::LogicalGet &get);
    Result<NodeId> BuildChunkGet(duckdb::LogicalColumnDataGet &get);
    Result<NodeId> BuildEmptyResult(duckdb::LogicalEmptyResult &empty);

    Result<NodeId> BuildJoin(NodeId left, NodeId right, duckdb::LogicalComparisonJoin &join, exec::JoinKind kind);
    Result<NodeId> BuildComparisonJoin(duckdb::LogicalComparisonJoin &join);
    Result<NodeId> BuildDelimJoin(duckdb::LogicalComparisonJoin &join);
    Result<NodeId> BuildCrossProduct(duckdb::LogicalCrossProduct &cp);
    Result<NodeId> BuildMaterializedCTE(duckdb::LogicalMaterializedCTE &cte);
    Result<NodeId> BuildSetOperation(duckdb::LogicalSetOperation &setop);

    Result<NodeId> Build(duckdb::LogicalOperator &op);

    duckdb::Connection &con_;
    plan::PlannerConfig cfg_;
    plan::LogicalPlan plan_;

    std::map<uint64_t, NodeId> cte_subs_;
    std::map<const catalog::DataSource *, std::shared_ptr<const plan::SourceDescriptor>> descriptors_;
    std::vector<NodeId> delim_stack_;
    size_t num_empty_results_ = 0;
};

// Binds and optimizes `sql` with DuckDB and converts it into a Plume `LogicalPlan`.
Result<plan::LogicalPlan> BuildLogicalPlan(duckdb::Connection &con, const std::string &sql,
    const plan::PlannerConfig &config = {});

// Builds a `LogicalPlan` (see `BuildLogicalPlan`) then statically plans it into a `PhysicalPlan`.
Result<std::unique_ptr<plan::PhysicalPlan>> BuildPhysicalPlan(duckdb::Connection &con, 
    const std::string &sql, const plan::PlannerConfig &config = {});

struct FirstRound {
    plan::LogicalPlan remaining;
    // Its output schema is the query's.
    std::unique_ptr<plan::PhysicalPlan> plan;
};

// Builds a `LogicalPlan` (see `BuildLogicalPlan`) and plans its first round (`PlanNext`).
Result<FirstRound> PlanFirstRound(duckdb::Connection &con, const std::string &sql,
    const plan::PlannerConfig &config);

} // namespace plume::parser
