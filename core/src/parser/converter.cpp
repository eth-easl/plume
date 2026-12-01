#include "plume/parser/converter.hpp"

#include "plume/catalog/catalog.hpp"
#include "plume/catalog/local.hpp"
#include "plume/catalog/plume_remote.hpp"
#include "plume/common/result.hpp"
#include "plume/execution/operators/aggregate.hpp"
#include "plume/execution/operators/expand.hpp"
#include "plume/execution/operators/filter.hpp"
#include "plume/execution/operators/join.hpp"
#include "plume/execution/operators/limit.hpp"
#include "plume/execution/operators/projection.hpp"
#include "plume/execution/operators/sort.hpp"
#include "plume/execution/operators/top_n.hpp"
#include "plume/execution/operators/window.hpp"
#include "plume/expression/expression.hpp"
#include "plume/expression/function_registry.hpp"
#include "plume/parser/expression_translator.hpp"
#include "plume/parser/physical_plan.hpp"
#include "plume/parser/plan_builder.hpp"

#include "duckdb/catalog/catalog_entry/table_catalog_entry.hpp"
#include "duckdb/common/enums/logical_operator_type.hpp"
#include "duckdb/common/unique_ptr.hpp"
#include "duckdb/common/vector.hpp"
#include "duckdb/main/connection.hpp"
#include "duckdb/parser/constraints/not_null_constraint.hpp"
#include "duckdb/planner/expression.hpp"
#include "duckdb/planner/expression/bound_aggregate_expression.hpp"
#include "duckdb/planner/expression/bound_conjunction_expression.hpp"
#include "duckdb/planner/expression/bound_function_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_column_data_get.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_cross_product.hpp"
#include "duckdb/planner/operator/logical_distinct.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_empty_result.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_limit.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"
#include "duckdb/planner/operator/logical_order.hpp"
#include "duckdb/planner/operator/logical_set_operation.hpp"
#include "duckdb/planner/operator/logical_top_n.hpp"
#include "duckdb/planner/operator/logical_window.hpp"
#include "duckdb/planner/expression/bound_window_expression.hpp"
#include "duckdb/common/types/decimal.hpp"

#include <algorithm>
#include <cstdint>
#include <memory>
#include <numeric>
#include <optional>
#include <utility>

namespace plume::parser {

using duckdb::LogicalGet;
using duckdb::LogicalOperatorType;
using catalog::CreateTableSource;
using catalog::DataSource;
using catalog::kPlumeRemoteName;
using catalog::PlumeRemoteBindData;
using catalog::SourceCatalog;

namespace {

bool IsRuntimeTableFilter(const duckdb::Expression &e) {
    return e.GetExpressionClass() == duckdb::ExpressionClass::BOUND_FUNCTION &&
           e.Cast<duckdb::BoundFunctionExpression>().Function().GetName().GetIdentifierName().rfind(
               "__internal_tablefilter_", 0) == 0;
}

bool ContainsRuntimeTableFilter(const duckdb::Expression &e) {
    if (IsRuntimeTableFilter(e)) {
        return true;
    }
    bool found = false;
    duckdb::ExpressionIterator::EnumerateChildren(
        e, [&](const duckdb::Expression &child) { found = found || ContainsRuntimeTableFilter(child); });
    return found;
}

// Drops runtime filters from the top-level AND chain. Returns nullptr if nothing required is left.
Result<duckdb::unique_ptr<duckdb::Expression>> StripRuntimeTableFilters(duckdb::unique_ptr<duckdb::Expression> e) {
    if (IsRuntimeTableFilter(*e)) {
        return duckdb::unique_ptr<duckdb::Expression>();
    }
    if (e->GetExpressionType() == duckdb::ExpressionType::CONJUNCTION_AND) {
        auto &children = e->Cast<duckdb::BoundConjunctionExpression>().GetChildrenMutable();
        duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> kept;
        for (auto &child : children) {
            TRY(auto stripped, StripRuntimeTableFilters(std::move(child)));
            if (stripped) {
                kept.push_back(std::move(stripped));
            }
        }
        if (kept.empty()) {
            return duckdb::unique_ptr<duckdb::Expression>();
        }
        if (kept.size() == 1) {
            return std::move(kept[0]);
        }
        children = std::move(kept);
        return e;
    }
    if (ContainsRuntimeTableFilter(*e)) {
        return Error("Runtime table filter nested below a non-AND expression is not supported.",
                     ErrorKind::NotImplemented);
    }
    return e;
}

void RemapCombinedJoinRefs(expr::ExprNode &node, uint32_t duck_left_size, bool swapped, uint32_t left_size) {
    if (node.kind == expr::ExprKind::REFERENCE) {
        const bool from_duck_left = node.ref_index < duck_left_size;
        if (!swapped) {
            node.ref_index = from_duck_left ? node.ref_index : node.ref_index - duck_left_size + left_size;
        } else {
            node.ref_index = from_duck_left ? node.ref_index + left_size : node.ref_index - duck_left_size;
        }
    }
    for (auto &child : node.children) {
        RemapCombinedJoinRefs(child, duck_left_size, swapped, left_size);
    }
}

// Result type of DuckDB's sum over an avg argument.
ColumnType AvgSumType(const ColumnType &arg) {
    // NOTE: DOUBLE stays DOUBLE, DECIMAL(w,s) widens to DECIMAL(38,s), integers widen to HUGEINT.
    if (arg.id == TypeId::DOUBLE) {
        return ColumnType{TypeId::DOUBLE};
    }
    if (arg.id == TypeId::DECIMAL) {
        return ColumnType{TypeId::DECIMAL, duckdb::Decimal::MAX_WIDTH_DECIMAL, arg.decimal_scale};
    }
    return ColumnType{TypeId::HUGEINT};
}

} // namespace

Result<std::unique_ptr<PhysicalPlan>> Converter::Convert(duckdb::LogicalOperator &root) {
    TRY(auto root_node, Build(root));
    PlanBuilder::CollapseEarlyAggregates(root_node);
    if (cfg_.dynamic_filter) {
        PlanDynamicFilters(builder_, root_node, dyn_filter_ctx_, cfg_);
    }
    return builder_.Export(root_node);
}

uint32_t Converter::SplitCount(uint64_t estimated_rows) const {
    if (cfg_.max_splits <= 1 || cfg_.target_rows_per_split == 0) {
        return cfg_.max_splits; // parallelism disabled, or "split as far as allowed"
    }
    uint64_t n = (estimated_rows + cfg_.target_rows_per_split - 1) / cfg_.target_rows_per_split;
    if (n < 1) {
        n = 1;
    }
    if (n > cfg_.max_splits) {
        n = cfg_.max_splits;
    }
    return static_cast<uint32_t>(n);
}

Result<PlanBuilder::SharedOpNode> Converter::BuildProjection(duckdb::LogicalOperator &op) {
    TRY(auto prev, Build(*op.children[0]));

    auto t = std::make_shared<exec::ProjectionTemplate>();
    t->projections.reserve(op.expressions.size());
    for (auto &e : op.expressions) {
        TRY(auto proj, TranslateExpression(*e));
        t->projections.push_back(std::move(proj));
    }

    Schema out = exec::ProjectionSchema(t->projections, prev->output_schema);
    return builder_.After(std::move(prev), std::move(t), std::move(out));
}

Result<PlanBuilder::SharedOpNode> Converter::BuildFilter(duckdb::LogicalFilter &filter) {
    TRY(auto prev, Build(*filter.children[0]));

    TRY(auto filter_expr, CombinePredicates(filter.expressions));
    auto t = std::make_shared<exec::FilterTemplate>(filter_expr);
    Schema out = prev->output_schema; // filter preserves schema
    PlanBuilder::SharedOpNode cur = builder_.After(std::move(prev), std::move(t), std::move(out));

    if (!filter.projection_map.empty()) {
        auto proj_templ = std::make_shared<exec::ProjectionTemplate>();
        Schema proj_schema;
        for (auto idx : filter.projection_map) {
            const Column &col = cur->output_schema.columns[idx];
            proj_templ->projections.push_back(expr::ExprNode::Reference(static_cast<uint32_t>(idx), col.type));
            proj_schema.columns.push_back(col);
        }
        cur = builder_.After(std::move(cur), std::move(proj_templ), std::move(proj_schema));
    }
    return cur;
}

Result<PlanBuilder::SharedOpNode> Converter::BuildAggregate(duckdb::LogicalAggregate &agg) {
    TRY(auto prev, Build(*agg.children[0]));

    std::vector<ExprNode> groups;
    groups.reserve(agg.groups.size());
    for (auto &g : agg.groups) {
        TRY(auto key, TranslateExpression(*g));
        groups.push_back(std::move(key));
    }
    std::vector<exec::AggregateSpec> aggs;
    aggs.reserve(agg.expressions.size());
    for (auto &e : agg.expressions) {
        auto &agg = e->Cast<duckdb::BoundAggregateExpression>();
        TRY(auto spec, TranslateAggregate(agg));
        aggs.push_back(std::move(spec));
    }

    if (agg.grouping_sets.size() <= 1 && agg.grouping_functions.empty()) {
        return BuildGroupedAggregate(std::move(prev), std::move(groups), std::move(aggs), agg);
    }
    return BuildGroupingSets(std::move(prev), std::move(groups), std::move(aggs), agg);
}

Result<PlanBuilder::SharedOpNode> Converter::BuildGroupingSets(PlanBuilder::SharedOpNode prev,
        std::vector<ExprNode> groups, std::vector<exec::AggregateSpec> aggs, duckdb::LogicalAggregate &agg) {
    // Every input row is expanded into one row per grouping set (keys outside the set NULL, plus the
    // set's id and GROUPING() values), then aggregated by the keys, the id and the GROUPING() values.
    const auto num_input = static_cast<uint32_t>(prev->output_schema.columns.size());
    const auto num_groups = static_cast<uint32_t>(groups.size());
    const auto num_funcs = static_cast<uint32_t>(agg.grouping_functions.size());
    const ColumnType kBigint{TypeId::INT64};

    std::vector<duckdb::GroupingSet> sets = agg.grouping_sets;
    if (sets.empty()) {
        duckdb::GroupingSet all;
        for (duckdb::idx_t i = 0; i < num_groups; i++) {
            all.insert(duckdb::ProjectionIndex(i));
        }
        sets.push_back(std::move(all));
    }

    auto expand = std::make_shared<exec::ExpandTemplate>();
    for (size_t k = 0; k < sets.size(); k++) {
        const auto &set = sets[k];
        std::vector<ExprNode> list;
        for (uint32_t c = 0; c < num_input; c++) {
            list.push_back(expr::ExprNode::Reference(c, prev->output_schema.columns[c].type));
        }
        for (uint32_t g = 0; g < num_groups; g++) {
            if (set.count(duckdb::ProjectionIndex(g))) {
                list.push_back(groups[g]);
            } else {
                const auto type = groups[g].return_type;
                list.push_back(expr::ExprNode::Constant(duckdb::Value(ToLogicalType(type)), type));
            }
        }
        list.push_back(expr::ExprNode::Constant(duckdb::Value::BIGINT(static_cast<int64_t>(k)), kBigint));
        for (const auto &func : agg.grouping_functions) {
            int64_t value = 0;
            for (size_t i = 0; i < func.size(); i++) {
                if (!set.count(func[i])) {
                    value += int64_t(1) << (func.size() - (i + 1));
                }
            }
            list.push_back(expr::ExprNode::Constant(duckdb::Value::BIGINT(value), kBigint));
        }
        expand->projections.push_back(std::move(list));
    }
    Schema expanded = exec::ExpandSchema(*expand, prev->output_schema);
    auto cur = builder_.After(std::move(prev), std::move(expand), expanded);

    // group by keys ++ id ++ GROUPING() values
    std::vector<ExprNode> keys;
    for (uint32_t i = 0; i < num_groups + 1 + num_funcs; i++) {
        keys.push_back(expr::ExprNode::Reference(num_input + i, expanded.columns[num_input + i].type));
    }
    TRY(auto aggregated, BuildGroupedAggregate(std::move(cur), std::move(keys), std::move(aggs), agg));

    // DuckDB's layout: keys, aggregates, GROUPING() values
    const auto &out = aggregated->output_schema;
    const auto num_aggs = static_cast<uint32_t>(out.columns.size()) - (num_groups + 1 + num_funcs);
    auto proj = std::make_shared<exec::ProjectionTemplate>();
    Schema final_schema;
    auto add = [&](uint32_t idx) {
        proj->projections.push_back(expr::ExprNode::Reference(idx, out.columns[idx].type));
        final_schema.columns.push_back(out.columns[idx]);
    };
    for (uint32_t g = 0; g < num_groups; g++) {
        add(g);
    }
    for (uint32_t a = 0; a < num_aggs; a++) {
        add(num_groups + 1 + num_funcs + a);
    }
    for (uint32_t f = 0; f < num_funcs; f++) {
        add(num_groups + 1 + f);
    }
    return builder_.After(std::move(aggregated), std::move(proj), std::move(final_schema));
}

Result<PlanBuilder::SharedOpNode> Converter::BuildGroupedAggregate(PlanBuilder::SharedOpNode prev,
        std::vector<ExprNode> groups, std::vector<exec::AggregateSpec> aggs, duckdb::LogicalAggregate &agg) {
    const uint32_t num_groups = static_cast<uint32_t>(groups.size());
    bool two_phase = cfg_.early_aggregation;
    bool has_distinct = false;
    for (const auto &spec : aggs) {
        if (spec.distinct) {
            has_distinct = true;
            break;
        }
    }
    if (two_phase) {
        for (const auto &agg : aggs) {
            const std::string &f = agg.func_name;
            if (agg.distinct || (f != "sum" && f != "sum_no_overflow" && f != "count" && f != "count_star" &&
                                   f != "min" && f != "max" && f != "avg")) {
                two_phase = false;
                break;
            }
        }
    }

    auto single_phase = [&]() { return std::make_shared<exec::AggregateTemplate>(aggs, groups); };

    // single-phase aggregate (no early-aggregation)
    if (!two_phase) {
        std::vector<uint32_t> split_keys;
        uint32_t partitions = 1;
        bool bare_columns = num_groups > 0;
        for (const auto &g : groups) {
            if (g.kind != expr::ExprKind::REFERENCE) {
                bare_columns = false;
                break;
            }
        }
        if (bare_columns) {
            split_keys.reserve(num_groups);
            for (const auto &g : groups) {
                split_keys.push_back(g.ref_index);
            }
            if (has_distinct && agg.children[0]->has_estimated_cardinality) {
                // FIXME: this *8 factor is a bit arbitrary -> come up with a better solution
                partitions = SplitCount(agg.children[0]->estimated_cardinality * 8);
            } else if (!has_distinct && agg.has_estimated_cardinality) {
                partitions = SplitCount(agg.estimated_cardinality);
            } else {
                partitions = cfg_.max_splits;
            }
        }
        auto t = single_phase();
        Schema out = exec::AggregateSchema(*t, prev->output_schema);
        return builder_.Shuffle(std::move(prev), std::move(t), std::move(out), std::move(split_keys), partitions);
    }

    // two-phase aggregation
    auto early_agg = std::make_shared<PlanBuilder::EarlyAggregate>();
    early_agg->single_phase = single_phase();
    exec::AggregateTemplate desired_templ(aggs, groups);
    Schema desired = exec::AggregateSchema(desired_templ, prev->output_schema);

    std::vector<ColumnType> key_types;
    key_types.reserve(num_groups);
    for (const auto &g : groups) {
        key_types.push_back(g.return_type);
    }

    std::vector<exec::AggregateSpec> partials;
    std::vector<exec::AggregateSpec> combines;
    std::vector<ExprNode> finals;
    uint32_t pcol = num_groups; // next partial output column
    uint32_t ccol = num_groups; // next combine output column
    bool need_projection = false;

    const ColumnType kHugeint{TypeId::HUGEINT}; // sum over an integral partial
    const ColumnType kInt64{TypeId::INT64};     // count's result
    const ColumnType kDouble{TypeId::DOUBLE};

    auto partial_ref = [&](uint32_t idx, ColumnType type) { return expr::ExprNode::Reference(idx, type); };

    for (auto &agg : aggs) {
        const std::string &f = agg.func_name;
        if (f == "sum" || f == "sum_no_overflow" || f == "min" || f == "max") {
            // sum/min/max are self-combining and the combine preserves the type:
            // sum(decimal(38,s))->decimal(38,s), sum(hugeint)->hugeint, etc. 
            // sum_no_overflow only takes INT32/INT64-backed input
            partials.push_back({f, agg.return_type, agg.arguments});
            uint32_t pi = pcol++;
            const std::string combine = (f == "sum_no_overflow") ? "sum" : f;
            combines.push_back({combine, agg.return_type, {partial_ref(pi, agg.return_type)}});
            uint32_t ci = ccol++;
            finals.push_back(partial_ref(ci, agg.return_type));
        } else if (f == "count" || f == "count_star") {
            // count partial -> sum of counts; the sum widens (BIGINT->HUGEINT), so
            // cast back to the original count type in the post-projection.
            partials.push_back({f, agg.return_type, agg.arguments});
            uint32_t pi = pcol++;
            combines.push_back({"sum", kHugeint, {partial_ref(pi, agg.return_type)}});
            uint32_t ci = ccol++;
            finals.push_back(expr::ExprNode::Cast(partial_ref(ci, kHugeint), agg.return_type, /*try_cast=*/false));
            need_projection = true;
        } else { 
            // avg = sum / count. 
            // Like DuckDB's avg, sum exactly and only divide as DOUBLE at the end.
            const ColumnType sum_type = AvgSumType(agg.arguments.at(0).return_type);
            partials.push_back({"sum", sum_type, agg.arguments});
            uint32_t pi_sum = pcol++;
            partials.push_back({"count", kInt64, agg.arguments});
            uint32_t pi_cnt = pcol++;

            combines.push_back({"sum", sum_type, {partial_ref(pi_sum, sum_type)}});
            uint32_t ci_sum = ccol++;
            combines.push_back({"sum", kHugeint, {partial_ref(pi_cnt, kInt64)}});
            uint32_t ci_cnt = ccol++;

            ExprNode num = sum_type.id == TypeId::DOUBLE
                               ? partial_ref(ci_sum, kDouble)
                               : expr::ExprNode::Cast(partial_ref(ci_sum, sum_type), kDouble, false);
            ExprNode den = expr::ExprNode::Cast(partial_ref(ci_cnt, kHugeint), kDouble, false);
            ExprNode quotient = expr::ExprNode::Function("/", kDouble, {std::move(num), std::move(den)});
            finals.push_back(agg.return_type.id == TypeId::DOUBLE ? std::move(quotient)
                             : expr::ExprNode::Cast(std::move(quotient), agg.return_type, false));
            need_projection = true;
        }
    }

    // early aggregation node
    auto partial = std::make_shared<exec::AggregateTemplate>(std::move(partials), std::move(groups));
    Schema partial_out = exec::AggregateSchema(*partial, prev->output_schema);
    PlanBuilder::SharedOpNode produced = builder_.After(std::move(prev), std::move(partial), partial_out);
    early_agg->partial = produced;

    // final aggregation node
    std::vector<uint32_t> split_keys;
    uint32_t partitions = 1;
    if (num_groups > 0) {
        split_keys.reserve(num_groups);
        for (uint32_t i = 0; i < num_groups; i++) {
            split_keys.push_back(i);
        }
        partitions = agg.has_estimated_cardinality ? SplitCount(agg.estimated_cardinality) : cfg_.max_splits;
    }
    std::vector<expr::ExprNode> final_group_keys;
    final_group_keys.reserve(num_groups);
    for (uint32_t i = 0; i < num_groups; i++) {
        final_group_keys.push_back(expr::ExprNode::Reference(i, key_types[i]));
    }
    auto final_agg = std::make_shared<exec::AggregateTemplate>(std::move(combines), std::move(final_group_keys));
    Schema final_out = exec::AggregateSchema(*final_agg, partial_out);
    PlanBuilder::SharedOpNode cur = builder_.Shuffle(
        std::move(produced), std::move(final_agg), final_out, std::move(split_keys), partitions);

    if (need_projection) {
        auto proj = std::make_shared<exec::ProjectionTemplate>();
        for (uint32_t i = 0; i < num_groups; i++) {
            proj->projections.push_back(expr::ExprNode::Reference(i, key_types[i]));
        }
        for (auto &fe : finals) {
            proj->projections.push_back(std::move(fe));
        }
        cur = builder_.After(std::move(cur), std::move(proj), desired);
    }
    if (num_groups > 0) {
        cur->early_agg = std::move(early_agg);
    }
    return cur;
}

Result<PlanBuilder::SharedOpNode> Converter::BuildWindow(duckdb::LogicalWindow &window) {
    TRY(auto prev, Build(*window.children[0]));

    auto t = std::make_shared<exec::WindowTemplate>();
    for (auto &e : window.expressions) {
        if (e->GetExpressionClass() != duckdb::ExpressionClass::BOUND_WINDOW) {
            return Error("Unexpected expression in a WINDOW operator.", ErrorKind::NotImplemented);
        }
        auto &w = e->Cast<duckdb::BoundWindowExpression>();
        if (w.Filter() || w.Distinct() || w.IgnoreNulls() || !w.ArgOrders().empty() ||
            w.WindowExclude() != duckdb::WindowExcludeMode::NO_OTHER) {
            return Error("Window FILTER / DISTINCT / IGNORE NULLS / EXCLUDE / ordered arguments are not supported.",
                         ErrorKind::NotImplemented);
        }
        exec::WindowFunctionSpec spec;
        spec.return_type = FromLogicalType(w.GetReturnType());
        switch (w.GetExpressionType()) {
        case duckdb::ExpressionType::WINDOW_AGGREGATE:
            spec.kind = exec::WindowFunctionKind::AGGREGATE;
            break;
        case duckdb::ExpressionType::WINDOW_ROW_NUMBER:
            spec.kind = exec::WindowFunctionKind::ROW_NUMBER;
            break;
        case duckdb::ExpressionType::WINDOW_RANK:
            spec.kind = exec::WindowFunctionKind::RANK;
            break;
        case duckdb::ExpressionType::WINDOW_RANK_DENSE:
            spec.kind = exec::WindowFunctionKind::DENSE_RANK;
            break;
        default:
            return Error("Window function '" + w.GetName().GetIdentifierName() + "' is not supported.",
                         ErrorKind::NotImplemented);
        }
        for (auto &p : w.Partitions()) {
            TRY(auto part, TranslateExpression(*p));
            spec.partitions.push_back(std::move(part));
        }
        for (auto &o : w.OrderBy()) {
            exec::SortKey key;
            TRY(key.expr, TranslateExpression(*o.expression));
            key.order = o.type == duckdb::OrderType::DESCENDING ? exec::SortOrder::DESCENDING
                                                                 : exec::SortOrder::ASCENDING;
            key.null_order = o.null_order == duckdb::OrderByNullType::NULLS_FIRST ? exec::NullOrder::NULLS_FIRST
                                                                                    : exec::NullOrder::NULLS_LAST;
            spec.orders.push_back(std::move(key));
        }
        if (spec.kind == exec::WindowFunctionKind::AGGREGATE) {
            if (!w.AggregateFunction()) {
                return Error("Window aggregate without an aggregate function.", ErrorKind::NotImplemented);
            }
            spec.func_name = w.AggregateFunction()->GetName().GetIdentifierName();
            std::vector<duckdb::LogicalType> arg_types;
            for (auto &child : w.GetChildren()) {
                TRY(auto arg, TranslateExpression(*child));
                arg_types.push_back(ToLogicalType(arg.return_type));
                spec.arguments.push_back(std::move(arg));
            }
            TRYV(expr::ResolveAggregateFunction(spec.func_name, arg_types));

            using B = duckdb::WindowBoundary;
            const B start = w.WindowStart();
            const B end = w.WindowEnd();
            if (spec.orders.empty() || (start == B::UNBOUNDED_PRECEDING && end == B::UNBOUNDED_FOLLOWING)) {
                spec.frame = exec::WindowFrame::PARTITION; // without ORDER BY every row is a peer
            } else if (start == B::UNBOUNDED_PRECEDING && end == B::CURRENT_ROW_ROWS) {
                spec.frame = exec::WindowFrame::ROWS_TO_CURRENT;
            } else if (start == B::UNBOUNDED_PRECEDING && end == B::CURRENT_ROW_RANGE) {
                spec.frame = exec::WindowFrame::RANGE_TO_CURRENT;
            } else {
                return Error("Window frame is not supported.", ErrorKind::NotImplemented);
            }
        } else if (!w.GetChildren().empty()) {
            return Error("Window function arguments are not supported.", ErrorKind::NotImplemented);
        }
        t->functions.push_back(std::move(spec));
    }
    if (t->functions.empty()) {
        return prev;
    }

    // Split by the partition columns if every function partitions by the same plain columns.
    std::vector<uint32_t> keys;
    bool keyed = !t->functions[0].partitions.empty();
    for (const auto &p : t->functions[0].partitions) {
        if (p.kind != expr::ExprKind::REFERENCE) {
            keyed = false;
            break;
        }
        keys.push_back(p.ref_index);
    }
    for (const auto &f : t->functions) {
        keyed = keyed && f.partitions.size() == t->functions[0].partitions.size();
        for (size_t i = 0; keyed && i < f.partitions.size(); i++) {
            keyed = f.partitions[i].Equals(t->functions[0].partitions[i]);
        }
    }
    const uint64_t rows = window.children[0]->has_estimated_cardinality ? window.children[0]->estimated_cardinality
                                                                         : 0;
    const uint32_t splits = keyed ? (rows ? SplitCount(rows) : cfg_.max_splits) : 1;
    if (!keyed) {
        keys.clear();
    }
    Schema out = exec::WindowSchema(*t, prev->output_schema);
    return builder_.Shuffle(std::move(prev), std::move(t), std::move(out), std::move(keys), splits);
}

Result<PlanBuilder::SharedOpNode> Converter::BuildLimit(duckdb::LogicalLimit &limit) {
    TRY(auto prev, Build(*limit.children[0]));
    
    auto t = std::make_shared<exec::LimitTemplate>();
    if (limit.limit_val.Type() == duckdb::LimitNodeType::CONSTANT_VALUE) {
        t->has_limit = true;
        t->limit = limit.limit_val.GetConstantValue();
    } else if (limit.limit_val.Type() != duckdb::LimitNodeType::UNSET) {
        return Error("Only constant LIMIT is supported.", ErrorKind::NotImplemented);
    }
    if (limit.offset_val.Type() == duckdb::LimitNodeType::CONSTANT_VALUE) {
        t->offset = limit.offset_val.GetConstantValue();
    } else if (limit.offset_val.Type() != duckdb::LimitNodeType::UNSET) {
        return Error("Only constant OFFSET is supported.", ErrorKind::NotImplemented);
    }

    Schema out = prev->output_schema; // limit preserves schema
    // FIXME: We do not yet parallelize a global limit. As a result, this needs to gather all rows here.
    return builder_.Shuffle(std::move(prev), std::move(t), std::move(out), {}, 1);
}

Result<PlanBuilder::SharedOpNode> Converter::BuildOrder(duckdb::LogicalOrder &order) {
    if (!order.projection_map.empty()) {
        return Error("Order projection_map is not supported.", ErrorKind::NotImplemented);
    }

    TRY(auto prev, Build(*order.children[0]));

    std::vector<exec::SortKey> sort_keys;
    sort_keys.reserve(order.orders.size());
    for (auto &o : order.orders) {
        exec::SortKey key;
        TRY(key.expr, TranslateExpression(*o.expression));
        key.order = (o.type == duckdb::OrderType::DESCENDING) ? exec::SortOrder::DESCENDING
                                                                : exec::SortOrder::ASCENDING;
        key.null_order = (o.null_order == duckdb::OrderByNullType::NULLS_FIRST)
                                ? exec::NullOrder::NULLS_FIRST
                                : exec::NullOrder::NULLS_LAST;
        sort_keys.push_back(std::move(key));
    }
    auto t = std::make_shared<exec::SortTemplate>(std::move(sort_keys));

    Schema out = prev->output_schema; // sort preserves schema
    // FIXME: We have not yet implemented parallel sorting. As a result, we need to gather all rows here.
    return builder_.Shuffle(std::move(prev), std::move(t), std::move(out), {}, 1);
}

Result<PlanBuilder::SharedOpNode> Converter::BuildTopN(duckdb::LogicalTopN &top) {
    TRY(auto prev, Build(*top.children[0]));
    
    auto t = std::make_shared<exec::TopNTemplate>();
    t->sort_keys.reserve(top.orders.size());
    for (auto &o : top.orders) {
        exec::SortKey key;
        TRY(key.expr, TranslateExpression(*o.expression));
        key.order = (o.type == duckdb::OrderType::DESCENDING) ? exec::SortOrder::DESCENDING
                                                                : exec::SortOrder::ASCENDING;
        key.null_order = (o.null_order == duckdb::OrderByNullType::NULLS_FIRST)
                                ? exec::NullOrder::NULLS_FIRST
                                : exec::NullOrder::NULLS_LAST;
        t->sort_keys.push_back(std::move(key));
    }
    t->limit = top.limit;
    t->offset = top.offset;

    Schema schema = prev->output_schema; // top-n preserves schema
    // FIXME: We have not yet implemented a parallel top-n. As a result, this needs to gather all rows here.
    return builder_.Shuffle(std::move(prev), std::move(t), std::move(schema), {}, 1);
}

PlanBuilder::SharedOpNode Converter::DistinctRows(PlanBuilder::SharedOpNode node, uint64_t estimated_rows) {
    auto t = std::make_shared<exec::AggregateTemplate>();
    std::vector<uint32_t> keys;
    for (uint32_t i = 0; i < node->output_schema.columns.size(); i++) {
        t->group_keys.push_back(expr::ExprNode::Reference(i, node->output_schema.columns[i].type));
        keys.push_back(i);
    }
    Schema out = exec::AggregateSchema(*t, node->output_schema);
    return builder_.Shuffle(std::move(node), std::move(t), std::move(out), std::move(keys), SplitCount(estimated_rows));
}

Result<PlanBuilder::SharedOpNode> Converter::BuildDistinct(duckdb::LogicalDistinct &distinct) {
    if (distinct.order_by) {
        return Error("DISTINCT ON with ORDER BY is not supported.", ErrorKind::NotImplemented);
    }
    TRY(auto prev, Build(*distinct.children[0]));
    const auto num_cols = static_cast<uint32_t>(prev->output_schema.columns.size());
    const uint64_t estimated_rows = distinct.has_estimated_cardinality ? distinct.estimated_cardinality
                                                                       : distinct.children[0]->estimated_cardinality;

    // The targets as input columns.
    std::vector<uint32_t> targets;
    for (auto &e : distinct.distinct_targets) {
        if (e->GetExpressionClass() != duckdb::ExpressionClass::BOUND_REF) {
            return Error("DISTINCT over an expression is not supported.", ErrorKind::NotImplemented);
        }
        targets.push_back(static_cast<uint32_t>(e->Cast<duckdb::BoundReferenceExpression>().Index()));
    }
    std::vector<uint32_t> sorted_targets = targets;
    std::sort(sorted_targets.begin(), sorted_targets.end());
    sorted_targets.erase(std::unique(sorted_targets.begin(), sorted_targets.end()), sorted_targets.end());
    bool all_columns = sorted_targets.size() == num_cols;
    if (all_columns) {
        return DistinctRows(std::move(prev), estimated_rows);
    }

    // DISTINCT ON: group by the targets, any (the first) value of every other column.
    auto t = std::make_shared<exec::AggregateTemplate>();
    std::vector<int64_t> out_pos(num_cols, -1);
    for (uint32_t c : sorted_targets) {
        out_pos[c] = static_cast<int64_t>(t->group_keys.size());
        t->group_keys.push_back(expr::ExprNode::Reference(c, prev->output_schema.columns[c].type));
    }
    for (uint32_t c = 0; c < num_cols; c++) {
        if (out_pos[c] >= 0) {
            continue;
        }
        const ColumnType &type = prev->output_schema.columns[c].type;
        out_pos[c] = static_cast<int64_t>(t->group_keys.size() + t->aggregates.size());
        t->aggregates.push_back({"first", type, {expr::ExprNode::Reference(c, type)}});
    }
    Schema agg_out = exec::AggregateSchema(*t, prev->output_schema);
    Schema in_schema = prev->output_schema;
    auto cur = builder_.Shuffle(std::move(prev), std::move(t), agg_out, sorted_targets, SplitCount(estimated_rows));

    // back into the input's column order
    auto proj = std::make_shared<exec::ProjectionTemplate>();
    for (uint32_t c = 0; c < num_cols; c++) {
        const auto pos = static_cast<uint32_t>(out_pos[c]);
        proj->projections.push_back(expr::ExprNode::Reference(pos, agg_out.columns[pos].type));
    }
    return builder_.After(std::move(cur), std::move(proj), std::move(in_schema));
}

Result<PlanBuilder::SharedOpNode> Converter::BuildGet(duckdb::LogicalGet &get) {
    auto table = get.GetTable();
    std::shared_ptr<DataSource> data_source = nullptr;
    bool is_remote = false;
    if (!table && get.function.GetName().GetIdentifierName() == kPlumeRemoteName && get.bind_data) {
        data_source = get.bind_data->Cast<PlumeRemoteBindData>().info;
        if (!data_source->schema) {
            return Error("Remote data source should have been resolved by now.", ErrorKind::RuntimeError);
        }
        is_remote = true;
    }
    const duckdb::vector<duckdb::ColumnIndex> &column_ids = get.GetColumnIds();
    std::vector<bool> not_null_cols;
    if (table) {
        not_null_cols.assign(table->GetColumns().LogicalColumnCount(), false);
        for (auto &constraint : table->GetConstraints()) {
            if (constraint->type != duckdb::ConstraintType::NOT_NULL) {
                continue;
            }
            duckdb::idx_t col_idx = constraint->Cast<duckdb::NotNullConstraint>().index.index;
            if (col_idx < not_null_cols.size()) {
                not_null_cols[col_idx] = true;
            }
        }
    }

    Schema schema_scanned;
    schema_scanned.columns.reserve(column_ids.size());
    for (const auto &cid : column_ids) {
        if (cid.IsVirtualColumn()) {
            return Error("Virtual/row-id columns are not supported.", ErrorKind::NotImplemented);
        }
        const duckdb::idx_t idx = cid.GetPrimaryIndex();
        Column col;
        col.name = get.names[idx].GetIdentifierName();
        col.type = FromLogicalType(get.returned_types[idx]);
        if (data_source && idx < data_source->schema->columns.size()) {
            col.nullable = data_source->schema->columns[idx].nullable;
        } else if (table && idx < not_null_cols.size()) {
            col.nullable = !not_null_cols[idx];
        } else {
            col.nullable = true;
        }
        schema_scanned.columns.push_back(std::move(col));
    }
    
    std::vector<expr::ExprNode> filter_preds;                     // pipeline FILTER (scanned-position refs)
    std::shared_ptr<expr::ExprNode> pushed_filter_pred = nullptr; // reader pruning (storage-index refs)
    if (get.table_filters.HasFilters()) {
        std::vector<expr::ExprNode> pushed_filter_preds;
        for (auto &entry : get.table_filters) {
            const auto pos = static_cast<uint32_t>(entry.GetIndex().GetIndex());
            if (pos >= column_ids.size()) {
                return Error("Pushed-down filter on a non-scanned column.", ErrorKind::RuntimeError);
            }
            const duckdb::idx_t storage_idx = column_ids[pos].GetPrimaryIndex();
            const auto &filter = entry.Filter();

            // reconstruct filter
            // TODO: is this necessary for materialized tables?
            auto colref = duckdb::make_uniq<duckdb::BoundReferenceExpression>(get.returned_types[storage_idx], pos);
            TRY(auto reconstructed, TryCatch([&] { return filter.ToExpression(*colref); }));
            TRY(reconstructed, StripRuntimeTableFilters(std::move(reconstructed)));
            if (!reconstructed) {
                continue; // only runtime/accelerator filters, which Plume handles differently
            }
            TRY(auto filter_pred, TranslateExpression(*reconstructed));
            filter_preds.push_back(std::move(filter_pred));

            // filter pushed into stage preparation
            if (is_remote && cfg_.filter_pushdown) {
                auto sref = duckdb::make_uniq<duckdb::BoundReferenceExpression>(get.returned_types[storage_idx],
                                                                                storage_idx);
                TRY(auto sreconstructed, TryCatch([&] { return filter.ToExpression(*sref); }));
                TRY(sreconstructed, StripRuntimeTableFilters(std::move(sreconstructed)));
                TRY(auto spred, TranslateExpression(*sreconstructed));
                pushed_filter_preds.push_back(std::move(spred));
            }
        }

        if (!pushed_filter_preds.empty()) {
            if (pushed_filter_preds.size() == 1) {
                pushed_filter_pred = std::make_shared<ExprNode>(std::move(pushed_filter_preds[0]));
            } else {
                pushed_filter_pred = std::make_shared<ExprNode>(
                    expr::ExprNode::Conjunction(duckdb::ExpressionType::CONJUNCTION_AND, std::move(pushed_filter_preds)));
            }
        }
    }

    PlanBuilder::SharedOpNode cur;
    if (table) {
        data_source = CreateTableSource(table->name.GetIdentifierName(), schema_scanned);
        // TODO: do we need to push a projection if not all columns are to be read here?
        cur = builder_.Scan(data_source, schema_scanned, nullptr, nullptr);
    } else if (data_source) {
        LeafStage *leaf_stage;
        if (cfg_.projection_pushdown) {
            auto projection = std::make_shared<std::vector<uint32_t>>();
            projection->reserve(column_ids.size());
            for (auto &cid : column_ids) {
                projection->push_back(static_cast<uint32_t>(cid.GetPrimaryIndex()));
            }
            cur = builder_.Scan(data_source, schema_scanned, std::move(projection), pushed_filter_pred);
            leaf_stage = builder_.LeafStageAt(cur->stage_idx);
        } else {
            Schema schema_full = data_source->schema.value();
            cur = builder_.Scan(data_source, schema_full, nullptr, pushed_filter_pred);
            leaf_stage = builder_.LeafStageAt(cur->stage_idx);

            auto proj = std::make_shared<exec::ProjectionTemplate>();
            for (auto &cid : column_ids) {
                auto s = cid.GetPrimaryIndex();
                const Column &col = schema_full.columns[s];
                proj->projections.push_back(expr::ExprNode::Reference(static_cast<uint32_t>(s), col.type));
            }
            cur = builder_.After(std::move(cur), std::move(proj), schema_scanned);
        }
        leaf_stage->source_splits = SplitCount(data_source->cardinality_total);
    } else {
        return Error("Get has unknown source.", ErrorKind::NotImplemented);
    }

    if (!filter_preds.empty()) { // all filters may have been accelerator-only
        expr::ExprNode filter = filter_preds.size() == 1 ? std::move(filter_preds[0])
            : expr::ExprNode::Conjunction(duckdb::ExpressionType::CONJUNCTION_AND, std::move(filter_preds));
        auto t = std::make_shared<exec::FilterTemplate>(std::move(filter));
        cur = builder_.After(std::move(cur), std::move(t), schema_scanned); // filter preserves schema
    }

    // TODO: check if this is needed -> should prune unused filter columns away but no need for 
    //       double projections doing the same thing
    if (!get.projection_ids.empty()) {
        auto t = std::make_shared<exec::ProjectionTemplate>();
        Schema out;
        for (auto pid : get.projection_ids) {
            const Column &col = schema_scanned.columns[pid];
            t->projections.push_back(expr::ExprNode::Reference(static_cast<uint32_t>(pid), col.type));
            out.columns.push_back(col);
        }
        cur = builder_.After(std::move(cur), std::move(t), std::move(out));
    }
    return cur;
}

Result<PlanBuilder::SharedOpNode> Converter::BuildChunkGet(duckdb::LogicalColumnDataGet &get) {
    if (!get.collection) {
        return Error("CHUNK_GET has no backing collection.", ErrorKind::NotImplemented);
    }
    auto &collection = *get.collection;
    const size_t num_cols = get.chunk_types.size();

    Schema schema;
    schema.columns.reserve(num_cols);
    for (size_t c = 0; c < num_cols; c++) {
        Column col;
        col.name = "col" + std::to_string(c);
        col.type = FromLogicalType(get.chunk_types[c]);
        col.nullable = true;
        schema.columns.push_back(std::move(col));
    }

    const std::string table_name = "__chunk_get_" + std::to_string(get.table_index.index);

    std::string cols_ddl;
    for (size_t c = 0; c < num_cols; c++) {
        if (c) cols_ddl += ", ";
        cols_ddl += duckdb::SQLQuotedIdentifier::ToString(schema.columns[c].name) + " " +
                    get.chunk_types[c].ToString();
    }
    auto create = con_.Query("CREATE TABLE " + duckdb::SQLQuotedIdentifier::ToString(table_name) +
                             " (" + cols_ddl + ")");
    if (create->HasError()) {
        return Error("Failed to materialize CHUNK_GET table: " + create->GetError(), ErrorKind::RuntimeError);
    }

    const duckdb::idx_t num_rows = collection.Count();
    if (num_rows > 0) {
        auto rows = collection.GetRows();
        std::string insert =
            "INSERT INTO " + duckdb::SQLQuotedIdentifier::ToString(table_name) + " VALUES ";
        for (duckdb::idx_t r = 0; r < num_rows; r++) {
            if (r) insert += ", ";
            insert += "(";
            for (size_t c = 0; c < num_cols; c++) {
                if (c) insert += ", ";
                insert += rows.GetValue(static_cast<duckdb::idx_t>(c), r).ToSQLString();
            }
            insert += ")";
        }
        auto ins = con_.Query(insert);
        if (ins->HasError()) {
            return Error("Failed to materialize CHUNK_GET rows: " + ins->GetError(), ErrorKind::InvalidInput);
        }
    }

    auto blocks_source = CreateTableSource(table_name, schema);
    blocks_source->cardinality_total = static_cast<uint64_t>(num_rows);
    return builder_.Scan(std::move(blocks_source), schema, nullptr, nullptr);
}

Result<PlanBuilder::SharedOpNode> Converter::BuildEmptyResult(duckdb::LogicalEmptyResult &empty) {
    // DuckDB replaces subtrees it proves empty (e.g. by the sources' statistics) with an empty
    // result: scan an empty table of its types instead.
    Schema schema;
    std::string cols_ddl;
    for (size_t c = 0; c < empty.return_types.size(); c++) {
        Column col;
        col.name = "col" + std::to_string(c);
        col.type = FromLogicalType(empty.return_types[c]);
        col.nullable = true;
        if (c) cols_ddl += ", ";
        cols_ddl += duckdb::SQLQuotedIdentifier::ToString(col.name) + " " + empty.return_types[c].ToString();
        schema.columns.push_back(std::move(col));
    }
    if (schema.columns.empty()) {
        return Error("EMPTY_RESULT without columns.", ErrorKind::NotImplemented);
    }

    const std::string table_name = "__empty_result_" + std::to_string(num_empty_results_++);
    auto create = con_.Query("CREATE OR REPLACE TABLE " + duckdb::SQLQuotedIdentifier::ToString(table_name) +
                             " (" + cols_ddl + ")");
    if (create->HasError()) {
        return Error("Failed to materialize EMPTY_RESULT table: " + create->GetError(), ErrorKind::RuntimeError);
    }

    auto source = CreateTableSource(table_name, schema);
    source->cardinality_total = 0;
    return builder_.Scan(std::move(source), schema, nullptr, nullptr);
}

Result<PlanBuilder::SharedOpNode> Converter::BuildJoin(PlanBuilder::SharedOpNode left, 
        PlanBuilder::SharedOpNode right, duckdb::LogicalComparisonJoin &join, exec::JoinKind kind, 
        uint64_t left_card, uint64_t right_card) {
    uint32_t left_size_orig = static_cast<uint32_t>(left->output_schema.columns.size());
    uint32_t right_size_orig = static_cast<uint32_t>(right->output_schema.columns.size());

    // convert join conditions
    std::vector<uint32_t> left_keys;
    std::vector<uint32_t> right_keys;
    std::vector<bool> keys_match_null; // IS NOT DISTINCT FROM
    std::vector<const duckdb::JoinCondition *> residual_conditions;
    left_keys.reserve(join.conditions.size());
    right_keys.reserve(join.conditions.size());
    for (auto &cond : join.conditions) {
        if (!IsEquiCondition(cond)) {
            residual_conditions.push_back(&cond);
            continue;
        }
        uint32_t lk;
        if (cond.GetLHS().GetExpressionClass() == duckdb::ExpressionClass::BOUND_REF) {
            lk = static_cast<uint32_t>(cond.GetLHS().Cast<duckdb::BoundReferenceExpression>().Index());
        } else {
            TRY(auto value, TranslateExpression(cond.GetLHS()));
            auto type = value.return_type;
            std::tie(left, lk) = builder_.AppendColumn(std::move(left), std::move(value), type);
        }
        uint32_t rk;
        if (cond.GetRHS().GetExpressionClass() == duckdb::ExpressionClass::BOUND_REF) {
            rk = static_cast<uint32_t>(cond.GetRHS().Cast<duckdb::BoundReferenceExpression>().Index());
        } else {
            TRY(auto value, TranslateExpression(cond.GetRHS()));
            auto type = value.return_type;
            std::tie(right, rk) = builder_.AppendColumn(std::move(right), std::move(value), type);
        }
        left_keys.push_back(lk);
        right_keys.push_back(rk);
        keys_match_null.push_back(cond.GetComparisonType() == duckdb::ExpressionType::COMPARE_NOT_DISTINCT_FROM);
    }
    const bool has_equi_keys = !left_keys.empty();

    // FIXME: this works but is not the ideal way to do it in Dandelion
    bool is_broadcast_join = false;
    bool duck_swapped = false;
    if (!has_equi_keys) {
        is_broadcast_join = kind == exec::JoinKind::INNER;
        duck_swapped = is_broadcast_join && right_card > left_card;
        if (duck_swapped) {
            std::swap(left, right);
            std::swap(left_card, right_card);
            std::swap(left_size_orig, right_size_orig);
        }

        const auto broadcast_type = ColumnType{TypeId::INT32};
        uint32_t lk, rk;
        std::tie(left, lk) = builder_.AppendColumn(std::move(left),
            expr::ExprNode::Constant(duckdb::Value::INTEGER(0), broadcast_type), broadcast_type);
        std::tie(right, rk) = builder_.AppendColumn(std::move(right),
            expr::ExprNode::Constant(duckdb::Value::INTEGER(0), broadcast_type), broadcast_type);
        left_keys.push_back(lk);
        right_keys.push_back(rk);
    }

    // build template
    auto t = std::make_shared<exec::JoinTemplate>(left_keys, right_keys, right->output_schema, kind);
    t->keys_match_null = keys_match_null; // the broadcast key (if any) defaults to false
    const uint32_t left_size = static_cast<uint32_t>(left->output_schema.columns.size());
    const uint32_t right_size = static_cast<uint32_t>(right->output_schema.columns.size());
    if (!residual_conditions.empty()) {
        std::vector<expr::ExprNode> preds;
        preds.reserve(residual_conditions.size());
        // Before any swap, the DuckDB left child had this many columns.
        const uint32_t duck_left_size = duck_swapped ? right_size_orig : left_size_orig;
        for (auto *cond : residual_conditions) {
            if (!cond->IsComparison()) {
                // Since DuckDB v2 a join condition can be an arbitrary expression over
                // `duck_left ++ duck_right`; remap it onto Plume's `left ++ right`.
                TRY(auto pred, TranslateExpression(cond->GetJoinExpression()));
                RemapCombinedJoinRefs(pred, duck_left_size, duck_swapped, left_size);
                preds.push_back(std::move(pred));
                continue;
            }
            TRY(auto lhs, TranslateExpression(cond->GetLHS()));
            TRY(auto rhs, TranslateExpression(cond->GetRHS()));
            expr::OffsetReferences(duck_swapped ? lhs : rhs, left_size);
            preds.push_back(expr::ExprNode::Comparison(cond->GetComparisonType(), std::move(lhs), std::move(rhs)));
        }
        t->has_residual = true;
        t->residual = preds.size() == 1 ? std::move(preds[0])
            : expr::ExprNode::Conjunction(duckdb::ExpressionType::CONJUNCTION_AND, std::move(preds));
    }

    // compute partitions
    uint32_t probe_partitions;
    uint32_t build_partitions;
    std::vector<uint32_t> probe_split_columns;
    std::vector<uint32_t> build_split_columns;
    if (is_broadcast_join) {
        probe_partitions = SplitCount(left_card);
        build_partitions = 1;
        probe_split_columns.resize(left_size_orig);
        std::iota(probe_split_columns.begin(), probe_split_columns.end(), 0);
    } else if (kind == exec::JoinKind::MARK) {
        // NULL-aware: every instance must see whether the build side holds a NULL key, so the build
        // side is not split (each probe partition gets all of it).
        probe_partitions = SplitCount(left_card);
        build_partitions = 1;
        probe_split_columns = left_keys;
    } else {
        probe_partitions = SplitCount(std::max(left_card, right_card));
        build_partitions = probe_partitions;
        probe_split_columns = left_keys;
        build_split_columns = right_keys;
    }
    Schema natural = exec::JoinSchema(*t, left->output_schema); // the kind's natural layout
    PlanBuilder::SharedOpNode cur = builder_.Join(left, right, std::move(t), natural,
        std::move(probe_split_columns), std::move(build_split_columns), probe_partitions, build_partitions);
    
    // record the join for dynamic filter planning once the graph is built
    if (cfg_.dynamic_filter && has_equi_keys) {
        dyn_filter_ctx_.join_index[cur.get()] = dyn_filter_ctx_.joins.size();
        dyn_filter_ctx_.joins.push_back(EquiJoin{left, right, kind, left_keys, right_keys, keys_match_null});
    }

    const bool has_left = kind != exec::JoinKind::RIGHT_SEMI && kind != exec::JoinKind::RIGHT_ANTI;
    const bool has_right = kind != exec::JoinKind::SEMI && kind != exec::JoinKind::ANTI &&
                           kind != exec::JoinKind::MARK;
    const bool has_mark = kind == exec::JoinKind::MARK;

    // removed unused columns
    if (!join.left_projection_map.empty() || !join.right_projection_map.empty() ||
        left_size != left_size_orig || right_size != right_size_orig) {
        auto t2 = std::make_shared<exec::ProjectionTemplate>();
        Schema out;
        auto add = [&](uint32_t natural_idx) {
            const Column &col = natural.columns[natural_idx];
            t2->projections.push_back(expr::ExprNode::Reference(natural_idx, col.type));
            out.columns.push_back(col);
        };
        const auto &natural_left_map = duck_swapped ? join.right_projection_map : join.left_projection_map;
        const auto &natural_right_map = duck_swapped ? join.left_projection_map : join.right_projection_map;
        const uint32_t right_off = has_left ? left_size : 0;
        if (has_left) {
            if (natural_left_map.empty()) {
                for (uint32_t i = 0; i < left_size_orig; i++) {
                    add(i);
                }
            } else {
                for (auto li : natural_left_map) {
                    add(static_cast<uint32_t>(li));
                }
            }
        }
        if (has_right) {
            if (natural_right_map.empty()) {
                for (uint32_t i = 0; i < right_size_orig; i++) {
                    add(right_off + i);
                }
            } else {
                for (auto ri : natural_right_map) {
                    add(right_off + static_cast<uint32_t>(ri));
                }
            }
        }
        if (has_mark) {
            add(left_size); // the marker follows the left columns
        }
        cur = builder_.After(std::move(cur), std::move(t2), std::move(out));
    }
    return cur;
}

Result<PlanBuilder::SharedOpNode> Converter::BuildComparisonJoin(duckdb::LogicalComparisonJoin &join) {
    TRY(auto kind, JoinKindFromType(join.join_type));
    TRY(auto left, Build(*join.children[0]));
    TRY(auto right, Build(*join.children[1]));
    return BuildJoin(std::move(left), std::move(right), join, kind,
                     join.children[0]->estimated_cardinality, join.children[1]->estimated_cardinality);
}

Result<PlanBuilder::SharedOpNode> Converter::BuildDelimJoin(duckdb::LogicalComparisonJoin &join) {
    TRY(auto kind, JoinKindFromType(join.join_type));

    const size_t delim_idx = join.delim_flipped ? 1 : 0;
    const size_t other_idx = 1 - delim_idx;

    // build delim side
    TRY(auto delim_side, Build(*join.children[delim_idx]));

    // build distinct aggregate
    std::vector<uint32_t> delim_cols;
    auto delim_templ = std::make_shared<exec::AggregateTemplate>();
    delim_cols.reserve(join.duplicate_eliminated_columns.size());
    delim_templ->group_keys.reserve(delim_cols.size());
    for (auto &e : join.duplicate_eliminated_columns) {
        TRY(auto idx, JoinKeyIndex(*e)); // BoundReference into the delim side's output
        delim_cols.push_back(idx);
        const Column &col = delim_side->output_schema.columns[idx];
        delim_templ->group_keys.push_back(expr::ExprNode::Reference(idx, col.type));
    }
    if (delim_cols.empty()) {
        return Error("DELIM join without duplicate-eliminated columns.", ErrorKind::NotImplemented);
    }
    Schema delim_schema = exec::AggregateSchema(*delim_templ, delim_side->output_schema);
    auto delim_splits = SplitCount(join.children[delim_idx]->estimated_cardinality);
    PlanBuilder::SharedOpNode delim = builder_.Shuffle(
        delim_side, std::move(delim_templ), std::move(delim_schema), delim_cols, delim_splits);

    // build other side
    delim_stack_.push_back(std::move(delim));
    auto other_result = Build(*join.children[other_idx]); // a DELIM_GET inside resolves to the delim set
    delim_stack_.pop_back();
    TRY(auto other_side, std::move(other_result));

    PlanBuilder::SharedOpNode left = join.delim_flipped ? other_side : delim_side;
    PlanBuilder::SharedOpNode right = join.delim_flipped ? delim_side : other_side;

    return BuildJoin(std::move(left), std::move(right), join, kind,
                     join.children[0]->estimated_cardinality, join.children[1]->estimated_cardinality);
}

Result<PlanBuilder::SharedOpNode> Converter::BuildCrossProduct(duckdb::LogicalCrossProduct &cp) {
    TRY(auto left, Build(*cp.children[0]));
    TRY(auto right, Build(*cp.children[1]));
    uint64_t left_card = cp.children[0]->estimated_cardinality;
    uint64_t right_card = cp.children[1]->estimated_cardinality;

    bool swapped = right_card > left_card;
    if (swapped) {
        std::swap(left, right);
        std::swap(left_card, right_card);
    }

    const uint32_t left_size_orig = static_cast<uint32_t>(left->output_schema.columns.size());
    const uint32_t right_size_orig = static_cast<uint32_t>(right->output_schema.columns.size());

    uint32_t partitions = SplitCount(left_card);
    std::vector<uint32_t> probe_split_columns(left_size_orig);
    std::iota(probe_split_columns.begin(), probe_split_columns.end(), 0);

    const auto broadcast_type = ColumnType{TypeId::INT32};
    uint32_t lk, rk;
    std::tie(left, lk) = builder_.AppendColumn(std::move(left),
        expr::ExprNode::Constant(duckdb::Value::INTEGER(0), broadcast_type), broadcast_type);
    std::tie(right, rk) = builder_.AppendColumn(std::move(right),
        expr::ExprNode::Constant(duckdb::Value::INTEGER(0), broadcast_type), broadcast_type);

    auto t = std::make_shared<exec::JoinTemplate>(std::vector<uint32_t>{lk}, std::vector<uint32_t>{rk},
        right->output_schema, exec::JoinKind::INNER);
    const uint32_t right_off = static_cast<uint32_t>(left->output_schema.columns.size()); // post-append
    Schema natural = exec::JoinSchema(*t, left->output_schema);
    PlanBuilder::SharedOpNode cur = builder_.Join(left, right, std::move(t), natural,
        std::move(probe_split_columns), {}, partitions, /*build_num_splits=*/1);

    auto t2 = std::make_shared<exec::ProjectionTemplate>();
    Schema out;
    auto add = [&](uint32_t natural_idx) {
        const Column &col = natural.columns[natural_idx];
        t2->projections.push_back(expr::ExprNode::Reference(natural_idx, col.type));
        out.columns.push_back(col);
    };
    if (!swapped) {
        for (uint32_t i = 0; i < left_size_orig; i++) add(i);
        for (uint32_t i = 0; i < right_size_orig; i++) add(right_off + i);
    } else {
        for (uint32_t i = 0; i < right_size_orig; i++) add(right_off + i);
        for (uint32_t i = 0; i < left_size_orig; i++) add(i);
    }
    return builder_.After(std::move(cur), std::move(t2), std::move(out));
}

Result<PlanBuilder::SharedOpNode> Converter::BuildMaterializedCTE(duckdb::LogicalMaterializedCTE &cte) {
    TRY(auto def, Build(*cte.children[0]));
    cte_subs_[cte.table_index.index] = std::move(def);
    auto body = Build(*cte.children[1]);
    cte_subs_.erase(cte.table_index.index);
    return body;
}

Result<PlanBuilder::SharedOpNode> Converter::BuildSetOperation(duckdb::LogicalSetOperation &setop) {
    std::vector<PlanBuilder::SharedOpNode> inputs;
    uint64_t total_rows = 0;
    for (auto &child : setop.children) {
        TRY(auto in, Build(*child));
        inputs.push_back(std::move(in));
        total_rows += child->has_estimated_cardinality ? child->estimated_cardinality : 0;
    }
    if (inputs.empty()) {
        return Error("Set operation without inputs.", ErrorKind::NotImplemented);
    }
    Schema schema = inputs[0]->output_schema;
    for (size_t i = 1; i < inputs.size(); i++) {
        const auto &cols = inputs[i]->output_schema.columns;
        if (cols.size() != schema.columns.size()) {
            return Error("Set operation inputs differ in their column count.", ErrorKind::InvalidInput);
        }
        for (size_t c = 0; c < cols.size(); c++) {
            if (!(cols[c].type == schema.columns[c].type)) {
                return Error("Set operation inputs differ in their column types.", ErrorKind::NotImplemented);
            }
            schema.columns[c].nullable = schema.columns[c].nullable || cols[c].nullable;
        }
    }
    const uint64_t estimated_rows = setop.has_estimated_cardinality ? setop.estimated_cardinality : total_rows;

    PlanBuilder::SharedOpNode cur;
    switch (setop.type) {
    case LogicalOperatorType::LOGICAL_UNION: {
        const uint32_t splits = SplitCount(total_rows);
        std::vector<uint32_t> keys;
        if (splits > 1) {
            keys.resize(schema.columns.size());
            std::iota(keys.begin(), keys.end(), 0);
        }
        cur = builder_.Union(inputs, schema, keys, splits);
        break;
    }
    case LogicalOperatorType::LOGICAL_EXCEPT:
    case LogicalOperatorType::LOGICAL_INTERSECT: {
        if (inputs.size() != 2) {
            return Error("EXCEPT / INTERSECT must have exactly two inputs.", ErrorKind::InvalidInput);
        }
        if (setop.setop_all) {
            return Error("EXCEPT ALL / INTERSECT ALL are not supported.", ErrorKind::NotImplemented);
        }
        // Like DuckDB: an ANTI (EXCEPT) or SEMI (INTERSECT) join over every column, NULLs matching.
        std::vector<uint32_t> keys(schema.columns.size());
        std::iota(keys.begin(), keys.end(), 0);
        const auto kind = setop.type == LogicalOperatorType::LOGICAL_EXCEPT ? exec::JoinKind::ANTI
                                                                             : exec::JoinKind::SEMI;
        auto t = std::make_shared<exec::JoinTemplate>(keys, keys, inputs[1]->output_schema, kind);
        t->keys_match_null.assign(keys.size(), true);
        Schema natural = exec::JoinSchema(*t, inputs[0]->output_schema);
        const uint64_t left_rows = setop.children[0]->estimated_cardinality;
        const uint64_t right_rows = setop.children[1]->estimated_cardinality;
        const uint32_t splits = SplitCount(std::max(left_rows, right_rows));
        cur = builder_.Join(inputs[0], inputs[1], std::move(t), std::move(natural), keys, keys, splits, splits);
        break;
    }
    default:
        return Error("Unsupported set operation '" + setop.GetName() + "'.", ErrorKind::NotImplemented);
    }

    if (!setop.setop_all) {
        cur = DistinctRows(std::move(cur), estimated_rows);
    }
    return cur;
}

Result<PlanBuilder::SharedOpNode> Converter::Build(duckdb::LogicalOperator &op) {
    Result<PlanBuilder::SharedOpNode> built = PlanBuilder::SharedOpNode{};
    switch (op.type) {
    case LogicalOperatorType::LOGICAL_PROJECTION:
        built = BuildProjection(op);
        break;

    case LogicalOperatorType::LOGICAL_FILTER:
        built = BuildFilter(op.Cast<duckdb::LogicalFilter>());
        break;

    case LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY:
        built = BuildAggregate(op.Cast<duckdb::LogicalAggregate>());
        break;

    case LogicalOperatorType::LOGICAL_WINDOW:
        built = BuildWindow(op.Cast<duckdb::LogicalWindow>());
        break;

    case LogicalOperatorType::LOGICAL_LIMIT:
        built = BuildLimit(op.Cast<duckdb::LogicalLimit>());
        break;

    case LogicalOperatorType::LOGICAL_ORDER_BY:
        built = BuildOrder(op.Cast<duckdb::LogicalOrder>());
        break;

    case LogicalOperatorType::LOGICAL_TOP_N:
        built = BuildTopN(op.Cast<duckdb::LogicalTopN>());
        break;

    case LogicalOperatorType::LOGICAL_DISTINCT:
        built = BuildDistinct(op.Cast<duckdb::LogicalDistinct>());
        break;

    case LogicalOperatorType::LOGICAL_GET:
        built = BuildGet(op.Cast<duckdb::LogicalGet>());
        break;

    case LogicalOperatorType::LOGICAL_CHUNK_GET:
        built = BuildChunkGet(op.Cast<duckdb::LogicalColumnDataGet>());
        break;

    case LogicalOperatorType::LOGICAL_DELIM_GET:
        if (delim_stack_.empty()) {
            return Error("DELIM_GET outside of a DELIM join.", ErrorKind::NotImplemented);
        }
        built = delim_stack_.back();
        break;

    case LogicalOperatorType::LOGICAL_EMPTY_RESULT:
        built = BuildEmptyResult(op.Cast<duckdb::LogicalEmptyResult>());
        break;

    case LogicalOperatorType::LOGICAL_CTE_REF: {
        auto &ref = op.Cast<duckdb::LogicalCTERef>();
        auto it = cte_subs_.find(ref.cte_index.index);
        if (it == cte_subs_.end()) {
            return Error("Reference to a non-materialized CTE is not supported.",
                         ErrorKind::NotImplemented);
        }
        built = it->second;
        break;
    }

    case LogicalOperatorType::LOGICAL_DELIM_JOIN:
        built = BuildDelimJoin(op.Cast<duckdb::LogicalComparisonJoin>());
        break;

    case LogicalOperatorType::LOGICAL_COMPARISON_JOIN:
        built = BuildComparisonJoin(op.Cast<duckdb::LogicalComparisonJoin>());
        break;

    case LogicalOperatorType::LOGICAL_CROSS_PRODUCT:
        built = BuildCrossProduct(op.Cast<duckdb::LogicalCrossProduct>());
        break;

    case LogicalOperatorType::LOGICAL_UNION:
    case LogicalOperatorType::LOGICAL_EXCEPT:
    case LogicalOperatorType::LOGICAL_INTERSECT:
        built = BuildSetOperation(op.Cast<duckdb::LogicalSetOperation>());
        break;

    case LogicalOperatorType::LOGICAL_MATERIALIZED_CTE:
        built = BuildMaterializedCTE(op.Cast<duckdb::LogicalMaterializedCTE>());
        break;

    default:
        return Error("Unsupported logical operator '" + op.GetName() + "'.",
                     ErrorKind::NotImplemented);
    }

    TRY(auto node, std::move(built));
    if (cfg_.dynamic_filter && op.has_estimated_cardinality) {
        dyn_filter_ctx_.node_card.try_emplace(node.get(), op.estimated_cardinality);
    }
    return node;
}

namespace {

void NameOutputColumns(duckdb::LogicalOperator &root, Schema &schema) {
    duckdb::LogicalOperator *node = &root;
    while (node->type != LogicalOperatorType::LOGICAL_PROJECTION) {
        switch (node->type) {
        case LogicalOperatorType::LOGICAL_ORDER_BY:
        case LogicalOperatorType::LOGICAL_LIMIT:
        case LogicalOperatorType::LOGICAL_TOP_N:
            node = node->children[0].get();
            continue;
        default:
            return; // no projection to source aliases from
        }
    }
    for (size_t i = 0; i < node->expressions.size() && i < schema.columns.size(); i++) {
        const std::string name = node->expressions[i]->GetName().GetIdentifierName();
        if (!name.empty())
            schema.columns[i].name = name;
    }
}

} // namespace

Result<std::unique_ptr<PhysicalPlan>> BuildPhysicalPlan(duckdb::Connection &con, 
        const std::string &sql, const SourceCatalog &sources, const ConverterConfig &config) {
    // partial_aggregate_pushdown and grouping_sets rewrite aggregates into exported aggregate states
    // (AGGREGATE_STATE columns, combine_aggr/finalize), which Plume does not support. Plume
    // pre-aggregates itself and expands grouping sets (BuildGroupingSets) instead.
    auto disable = con.Query(
        "SET disabled_optimizers='compressed_materialization,partial_aggregate_pushdown,grouping_sets'");
    if (disable->HasError()) {
        return Error("Failed to configure optimizer: " + disable->GetError(), ErrorKind::InvalidInput);
    }

    TRY(auto plan, TryCatch([&] { return con.ExtractPlan(sql); }));

    Converter converter(con, sources, config);
    // DuckDB code called while converting (types, functions, ...) may throw.
    TRY(auto converted, TryCatch([&] { return converter.Convert(*plan); }));
    TRY(auto physical, std::move(converted));

    NameOutputColumns(*plan, physical->output_schema);
    return physical;
}

} // namespace plume::parser
