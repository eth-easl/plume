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
#include "plume/plan/planner.hpp"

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
#include "duckdb/planner/expression/bound_reference_expression.hpp"
#include "duckdb/planner/expression/bound_window_expression.hpp"
#include "duckdb/planner/expression_iterator.hpp"
#include "duckdb/planner/logical_operator.hpp"
#include "duckdb/planner/operator/logical_aggregate.hpp"
#include "duckdb/planner/operator/logical_column_data_get.hpp"
#include "duckdb/planner/operator/logical_comparison_join.hpp"
#include "duckdb/planner/operator/logical_cross_product.hpp"
#include "duckdb/planner/operator/logical_cteref.hpp"
#include "duckdb/planner/operator/logical_distinct.hpp"
#include "duckdb/planner/operator/logical_empty_result.hpp"
#include "duckdb/planner/operator/logical_filter.hpp"
#include "duckdb/planner/operator/logical_get.hpp"
#include "duckdb/planner/operator/logical_limit.hpp"
#include "duckdb/planner/operator/logical_materialized_cte.hpp"
#include "duckdb/planner/operator/logical_order.hpp"
#include "duckdb/planner/operator/logical_set_operation.hpp"
#include "duckdb/planner/operator/logical_top_n.hpp"
#include "duckdb/planner/operator/logical_window.hpp"

#include <cstdint>
#include <memory>
#include <numeric>
#include <optional>
#include <set>
#include <utility>

namespace plume::parser {

using catalog::CreateTableSource;
using catalog::DataSource;
using catalog::kPlumeRemoteName;
using catalog::PlumeRemoteBindData;
using duckdb::LogicalGet;
using duckdb::LogicalOperatorType;
using expr::ExprNode;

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

// Drops runtime filters from the top-level AND chain. 
// Returns nullptr if nothing required is left.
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

void ShiftRightReferences(ExprNode &node, uint32_t duck_left_size, uint32_t left_size) {
    if (node.kind == expr::ExprKind::REFERENCE && node.ref_index >= duck_left_size) {
        node.ref_index = node.ref_index - duck_left_size + left_size;
    }
    for (auto &child : node.children) {
        ShiftRightReferences(child, duck_left_size, left_size);
    }
}

ExprNode Conjunction(std::vector<ExprNode> preds) {
    if (preds.size() == 1) {
        return std::move(preds[0]);
    }
    return ExprNode::Conjunction(duckdb::ExpressionType::CONJUNCTION_AND, std::move(preds));
}

std::optional<uint64_t> EstimateOf(const duckdb::LogicalOperator &op) {
    if (!op.has_estimated_cardinality) {
        return std::nullopt;
    }
    return op.estimated_cardinality;
}

} // namespace

Result<plan::LogicalPlan> Converter::Convert(duckdb::LogicalOperator &root) {
    TRY(plan_.root, Build(root));
    return std::move(plan_);
}

Result<std::pair<NodeId, uint32_t>> Converter::AppendColumn(NodeId node, ExprNode value) {
    auto t = std::make_shared<exec::ProjectionTemplate>();
    Schema out = SchemaOf(node);
    for (uint32_t i = 0; i < out.columns.size(); i++) {
        t->projections.push_back(ExprNode::Reference(i, out.columns[i].type));
    }

    const uint32_t new_idx = WidthOf(node);
    const ColumnType type = value.return_type;
    t->projections.push_back(std::move(value));
    out.columns.push_back({"__key" + std::to_string(new_idx), type, /*nullable=*/true});
    
    TRY(const NodeId appended, plan_.AddOperator(node, std::move(t), out));
    return std::make_pair(appended, new_idx);
}

Result<NodeId> Converter::AddAggregate(NodeId input, std::vector<ExprNode> groups, std::vector<exec::AggregateSpec> aggs) {
    auto t = std::make_shared<exec::AggregateTemplate>(std::move(aggs), std::move(groups));
    const Schema out = exec::AggregateSchema(*t, SchemaOf(input));
    return plan_.AddOperator(input, std::move(t), out);
}

Result<NodeId> Converter::AddDistinct(NodeId node, std::optional<uint64_t> estimated_rows) {
    const Schema schema = SchemaOf(node);
    std::vector<ExprNode> groups;
    for (uint32_t i = 0; i < schema.columns.size(); i++) {
        groups.push_back(ExprNode::Reference(i, schema.columns[i].type));
    }
    TRY(const NodeId distinct, AddAggregate(node, std::move(groups), {}));
    plan_.SetEstimatedRows(distinct, estimated_rows);
    return distinct;
}

Result<NodeId> Converter::BuildProjection(duckdb::LogicalOperator &op) {
    TRY(auto prev, Build(*op.children[0]));

    auto t = std::make_shared<exec::ProjectionTemplate>();
    t->projections.reserve(op.expressions.size());
    for (auto &e : op.expressions) {
        TRY(auto proj, TranslateExpression(*e));
        t->projections.push_back(std::move(proj));
    }

    const Schema out = exec::ProjectionSchema(t->projections, SchemaOf(prev));
    return plan_.AddOperator(prev, std::move(t), out);
}

Result<NodeId> Converter::BuildFilter(duckdb::LogicalFilter &filter) {
    TRY(auto prev, Build(*filter.children[0]));

    // filter
    TRY(auto filter_expr, CombinePredicates(filter.expressions));
    const Schema schema = SchemaOf(prev);
    TRY(NodeId cur, plan_.AddOperator(prev, std::make_shared<exec::FilterTemplate>(filter_expr), schema));

    // project (remove columns no longer needed)
    if (!filter.projection_map.empty()) {
        auto proj = std::make_shared<exec::ProjectionTemplate>();
        Schema out;
        for (auto idx : filter.projection_map) {
            const Column &col = schema.columns[idx];
            proj->projections.push_back(ExprNode::Reference(static_cast<uint32_t>(idx), col.type));
            out.columns.push_back(col);
        }
        TRY(cur, plan_.AddOperator(cur, std::move(proj), out));
    }
    return cur;
}

Result<NodeId> Converter::BuildAggregate(duckdb::LogicalAggregate &agg) {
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
        TRY(auto spec, TranslateAggregate(e->Cast<duckdb::BoundAggregateExpression>()));
        aggs.push_back(std::move(spec));
    }

    if (agg.grouping_sets.size() <= 1 && agg.grouping_functions.empty()) {
        return AddAggregate(prev, std::move(groups), std::move(aggs));
    }
    return BuildGroupingSets(prev, std::move(groups), std::move(aggs), agg);
}

Result<NodeId> Converter::BuildGroupingSets(NodeId prev, std::vector<ExprNode> groups,
                                            std::vector<exec::AggregateSpec> aggs, duckdb::LogicalAggregate &agg) {
    // Every input row is expanded into one row per grouping set (keys outside the set NULL, plus the
    // set's id and GROUPING() values), then aggregated by the keys, the id and the GROUPING() values.
    const Schema input = SchemaOf(prev);
    const auto num_input = static_cast<uint32_t>(input.columns.size());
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
            list.push_back(ExprNode::Reference(c, input.columns[c].type));
        }
        for (uint32_t g = 0; g < num_groups; g++) {
            if (set.count(duckdb::ProjectionIndex(g))) {
                list.push_back(groups[g]);
            } else {
                const auto type = groups[g].return_type;
                list.push_back(ExprNode::Constant(duckdb::Value(ToLogicalType(type)), type));
            }
        }
        list.push_back(ExprNode::Constant(duckdb::Value::BIGINT(static_cast<int64_t>(k)), kBigint));
        for (const auto &func : agg.grouping_functions) {
            int64_t value = 0;
            for (size_t i = 0; i < func.size(); i++) {
                if (!set.count(func[i])) {
                    value += int64_t(1) << (func.size() - (i + 1));
                }
            }
            list.push_back(ExprNode::Constant(duckdb::Value::BIGINT(value), kBigint));
        }
        expand->projections.push_back(std::move(list));
    }
    const Schema expanded = exec::ExpandSchema(*expand, input);
    TRY(const NodeId cur, plan_.AddOperator(prev, std::move(expand), expanded));

    // group by keys ++ id ++ GROUPING() values
    std::vector<ExprNode> keys;
    for (uint32_t i = 0; i < num_groups + 1 + num_funcs; i++) {
        keys.push_back(ExprNode::Reference(num_input + i, expanded.columns[num_input + i].type));
    }
    TRY(const NodeId aggregated, AddAggregate(cur, std::move(keys), std::move(aggs)));
    plan_.SetEstimatedRows(aggregated, EstimateOf(agg));

    // DuckDB's layout: keys, aggregates, GROUPING() values
    const Schema out = SchemaOf(aggregated);
    const auto num_aggs = static_cast<uint32_t>(out.columns.size()) - (num_groups + 1 + num_funcs);
    auto proj = std::make_shared<exec::ProjectionTemplate>();
    Schema final_schema;
    auto add = [&](uint32_t idx) {
        proj->projections.push_back(ExprNode::Reference(idx, out.columns[idx].type));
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
    return plan_.AddOperator(aggregated, std::move(proj), final_schema);
}

Result<NodeId> Converter::BuildWindow(duckdb::LogicalWindow &window) {
    TRY(auto prev, Build(*window.children[0]));

    auto t = std::make_shared<exec::WindowTemplate>();
    for (auto &e : window.expressions) {
        if (e->GetExpressionClass() != duckdb::ExpressionClass::BOUND_WINDOW) {
            return Error("Unexpected expression in a WINDOW operator.", ErrorKind::NotImplemented);
        }
        auto &w = e->Cast<duckdb::BoundWindowExpression>();
        if (w.Filter() || w.Distinct() || w.IgnoreNulls() || !w.ArgOrders().empty() ||
            w.WindowExclude() != duckdb::WindowExcludeMode::NO_OTHER) {
            return Error("Window FILTER / DISTINCT / IGNORE NULLS / EXCLUDE / ordered arguments are not yet implemented.",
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
            TRY(auto key, TranslateSortKey(o));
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

    const Schema out = exec::WindowSchema(*t, SchemaOf(prev));
    return plan_.AddOperator(prev, std::move(t), out);
}

Result<NodeId> Converter::BuildLimit(duckdb::LogicalLimit &limit) {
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

    return plan_.AddOperator(prev, std::move(t), SchemaOf(prev));
}

Result<NodeId> Converter::BuildOrder(duckdb::LogicalOrder &order) {
    if (!order.projection_map.empty()) {
        return Error("Order projection_map is not supported.", ErrorKind::NotImplemented);
    }
    TRY(auto prev, Build(*order.children[0]));

    std::vector<exec::SortKey> sort_keys;
    sort_keys.reserve(order.orders.size());
    for (auto &o : order.orders) {
        TRY(auto key, TranslateSortKey(o));
        sort_keys.push_back(std::move(key));
    }

    return plan_.AddOperator(prev, std::make_shared<exec::SortTemplate>(std::move(sort_keys)), SchemaOf(prev));
}

Result<NodeId> Converter::BuildTopN(duckdb::LogicalTopN &top) {
    TRY(auto prev, Build(*top.children[0]));

    auto t = std::make_shared<exec::TopNTemplate>();
    t->sort_keys.reserve(top.orders.size());
    for (auto &o : top.orders) {
        TRY(auto key, TranslateSortKey(o));
        t->sort_keys.push_back(std::move(key));
    }
    t->limit = top.limit;
    t->offset = top.offset;

    return plan_.AddOperator(prev, std::move(t), SchemaOf(prev));
}

Result<NodeId> Converter::BuildDistinct(duckdb::LogicalDistinct &distinct) {
    if (distinct.order_by) {
        return Error("DISTINCT ON with ORDER BY is not supported.", ErrorKind::NotImplemented);
    }
    TRY(auto prev, Build(*distinct.children[0]));

    const Schema input = SchemaOf(prev);
    const auto num_cols = static_cast<uint32_t>(input.columns.size());
    const auto estimated_rows = distinct.has_estimated_cardinality ? EstimateOf(distinct)
                                                                   : EstimateOf(*distinct.children[0]);

    std::set<uint32_t> targets;
    for (auto &e : distinct.distinct_targets) {
        if (e->GetExpressionClass() != duckdb::ExpressionClass::BOUND_REF) {
            return Error("DISTINCT over an expression is not supported.", ErrorKind::NotImplemented);
        }
        targets.insert(static_cast<uint32_t>(e->Cast<duckdb::BoundReferenceExpression>().Index()));
    }
    if (targets.size() == num_cols) {
        return AddDistinct(prev, estimated_rows);
    }

    // DISTINCT ON: group by the targets, any (the first) value of every other column.
    std::vector<ExprNode> groups;
    std::vector<exec::AggregateSpec> aggs;
    std::vector<uint32_t> out_pos(num_cols);
    for (uint32_t c : targets) {
        out_pos[c] = static_cast<uint32_t>(groups.size());
        groups.push_back(ExprNode::Reference(c, input.columns[c].type));
    }
    for (uint32_t c = 0; c < num_cols; c++) {
        if (targets.count(c)) {
            continue;
        }
        const ColumnType &type = input.columns[c].type;
        out_pos[c] = static_cast<uint32_t>(targets.size() + aggs.size());
        aggs.push_back({"first", type, {ExprNode::Reference(c, type)}});
    }
    TRY(const NodeId cur, AddAggregate(prev, std::move(groups), std::move(aggs)));
    plan_.SetEstimatedRows(cur, estimated_rows);

    // back into the input's column order
    const Schema agg_out = SchemaOf(cur);
    auto proj = std::make_shared<exec::ProjectionTemplate>();
    for (uint32_t c = 0; c < num_cols; c++) {
        proj->projections.push_back(ExprNode::Reference(out_pos[c], agg_out.columns[out_pos[c]].type));
    }
    return plan_.AddOperator(cur, std::move(proj), input);
}

std::shared_ptr<plan::ScanSource> Converter::NewScan(std::shared_ptr<DataSource> source) {
    auto &descriptor = descriptors_[source.get()];
    if (!descriptor) {
        descriptor = std::make_shared<const plan::SourceDescriptor>(catalog::Describe(*source));
    }
    auto scan = std::make_shared<plan::ScanSource>();
    scan->source = descriptor;
    scan->data_source = std::move(source);
    return scan;
}

Result<NodeId> Converter::BuildGet(duckdb::LogicalGet &get) {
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

    std::vector<ExprNode> filter_preds;                     // pipeline FILTER (scanned-position refs)
    std::shared_ptr<ExprNode> pushed_filter_pred = nullptr; // reader pruning (storage-index refs)
    if (get.table_filters.HasFilters()) {
        std::vector<ExprNode> pushed_filter_preds;
        for (auto &entry : get.table_filters) {
            const auto pos = static_cast<uint32_t>(entry.GetIndex().GetIndex());
            if (pos >= column_ids.size()) {
                return Error("Pushed-down filter on a non-scanned column.", ErrorKind::RuntimeError);
            }
            const duckdb::idx_t storage_idx = column_ids[pos].GetPrimaryIndex();
            const auto &filter = entry.Filter();

            auto colref = duckdb::make_uniq<duckdb::BoundReferenceExpression>(get.returned_types[storage_idx], pos);
            TRY(auto reconstructed, TryCatch([&] { return filter.ToExpression(*colref); }));
            TRY(reconstructed, StripRuntimeTableFilters(std::move(reconstructed)));
            if (!reconstructed) {
                continue; // only runtime/accelerator filters, which Plume handles differently
            }
            TRY(auto filter_pred, TranslateExpression(*reconstructed));
            filter_preds.push_back(std::move(filter_pred));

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
            pushed_filter_pred = std::make_shared<ExprNode>(Conjunction(std::move(pushed_filter_preds)));
        }
    }

    NodeId cur;
    if (table) {
        auto scan = NewScan(CreateTableSource(table->name.GetIdentifierName(), schema_scanned));
        cur = plan_.AddScan(std::move(scan), schema_scanned);
    } else if (data_source) {
        auto scan = NewScan(data_source);
        scan->pushed_filter = pushed_filter_pred;
        if (cfg_.projection_pushdown) {
            scan->projection = std::make_shared<std::vector<uint32_t>>();
            for (auto &cid : column_ids) {
                scan->projection->push_back(static_cast<uint32_t>(cid.GetPrimaryIndex()));
            }
            cur = plan_.AddScan(std::move(scan), schema_scanned);
        } else {
            const Schema schema_full = data_source->schema.value();
            cur = plan_.AddScan(std::move(scan), schema_full);
            auto proj = std::make_shared<exec::ProjectionTemplate>();
            for (auto &cid : column_ids) {
                const auto s = cid.GetPrimaryIndex();
                proj->projections.push_back(ExprNode::Reference(static_cast<uint32_t>(s), schema_full.columns[s].type));
            }
            TRY(cur, plan_.AddOperator(cur, std::move(proj), schema_scanned));
        }
    } else {
        return Error("Get has unknown source.", ErrorKind::NotImplemented);
    }

    if (!filter_preds.empty()) { // all filters may have been accelerator-only
        auto t = std::make_shared<exec::FilterTemplate>(Conjunction(std::move(filter_preds)));
        TRY(cur, plan_.AddOperator(cur, std::move(t), schema_scanned));
    }

    if (!get.projection_ids.empty()) {
        auto t = std::make_shared<exec::ProjectionTemplate>();
        Schema out;
        for (auto pid : get.projection_ids) {
            const Column &col = schema_scanned.columns[pid];
            t->projections.push_back(ExprNode::Reference(static_cast<uint32_t>(pid), col.type));
            out.columns.push_back(col);
        }
        TRY(cur, plan_.AddOperator(cur, std::move(t), out));
    }
    return cur;
}

Result<NodeId> Converter::BuildChunkGet(duckdb::LogicalColumnDataGet &get) {
    if (!get.collection) {
        return Error("CHUNK_GET has no backing collection.", ErrorKind::NotImplemented);
    }
    auto &collection = *get.collection;
    const size_t num_cols = get.chunk_types.size();

    Schema schema;
    schema.columns.reserve(num_cols);
    for (size_t c = 0; c < num_cols; c++) {
        schema.columns.push_back({"col" + std::to_string(c), FromLogicalType(get.chunk_types[c]), /*nullable=*/true});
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
        std::string insert = "INSERT INTO " + duckdb::SQLQuotedIdentifier::ToString(table_name) + " VALUES ";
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

    auto source = CreateTableSource(table_name, schema);
    source->cardinality_total = static_cast<uint64_t>(num_rows);
    return plan_.AddScan(NewScan(std::move(source)), schema);
}

Result<NodeId> Converter::BuildEmptyResult(duckdb::LogicalEmptyResult &empty) {
    // NOTE: DuckDB replaces subtrees it proves empty with an empty result. Plume just reads from
    //       an empty tabl with the same schema instead.
    // TODO: check if there is a better way to this
    Schema schema;
    std::string cols_ddl;
    for (size_t c = 0; c < empty.return_types.size(); c++) {
        Column col{"col" + std::to_string(c), FromLogicalType(empty.return_types[c]), /*nullable=*/true};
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
    return plan_.AddScan(NewScan(std::move(source)), schema);
}

Result<NodeId> Converter::BuildJoin(NodeId left, NodeId right, duckdb::LogicalComparisonJoin &join,
                                    exec::JoinKind kind) {
    const uint32_t left_size_orig = WidthOf(left);
    const uint32_t right_size_orig = WidthOf(right);

    // Equi conditions become key columns (computed keys are appended to their side).
    std::vector<uint32_t> left_keys;
    std::vector<uint32_t> right_keys;
    std::vector<bool> keys_match_null; // IS NOT DISTINCT FROM
    std::vector<const duckdb::JoinCondition *> residual_conditions;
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
            TRY(auto appended, AppendColumn(left, std::move(value)));
            std::tie(left, lk) = appended;
        }
        uint32_t rk;
        if (cond.GetRHS().GetExpressionClass() == duckdb::ExpressionClass::BOUND_REF) {
            rk = static_cast<uint32_t>(cond.GetRHS().Cast<duckdb::BoundReferenceExpression>().Index());
        } else {
            TRY(auto value, TranslateExpression(cond.GetRHS()));
            TRY(auto appended, AppendColumn(right, std::move(value)));
            std::tie(right, rk) = appended;
        }
        left_keys.push_back(lk);
        right_keys.push_back(rk);
        keys_match_null.push_back(cond.GetComparisonType() == duckdb::ExpressionType::COMPARE_NOT_DISTINCT_FROM);
    }
    auto t = std::make_shared<exec::JoinTemplate>(left_keys, right_keys, SchemaOf(right), kind);
    t->keys_match_null = keys_match_null;

    const uint32_t left_size = WidthOf(left);
    const uint32_t right_size = WidthOf(right);
    if (!residual_conditions.empty()) {
        std::vector<ExprNode> preds;
        for (auto *cond : residual_conditions) {
            if (!cond->IsComparison()) {
                // An arbitrary expression over DuckDB's left ++ right.
                TRY(auto pred, TranslateExpression(cond->GetJoinExpression()));
                ShiftRightReferences(pred, left_size_orig, left_size);
                preds.push_back(std::move(pred));
                continue;
            }
            TRY(auto lhs, TranslateExpression(cond->GetLHS()));
            TRY(auto rhs, TranslateExpression(cond->GetRHS()));
            expr::OffsetReferences(rhs, left_size);
            preds.push_back(ExprNode::Comparison(cond->GetComparisonType(), std::move(lhs), std::move(rhs)));
        }
        t->has_residual = true;
        t->residual = Conjunction(std::move(preds));
    }
    TRY(const NodeId joined, plan_.AddJoin(left, right, std::move(t)));

    // Drop the appended key columns and the columns DuckDB doesn't need.
    if (join.left_projection_map.empty() && join.right_projection_map.empty() 
        && left_size == left_size_orig && right_size == right_size_orig) {
        return joined;
    }
    const Schema natural = SchemaOf(joined);
    const bool has_left = plan::HasLeftColumns(kind);
    const uint32_t right_offset = has_left ? left_size : 0;
    auto proj = std::make_shared<exec::ProjectionTemplate>();
    Schema schema_out;
    auto add_col = [&](uint32_t natural_idx) {
        proj->projections.push_back(ExprNode::Reference(natural_idx, natural.columns[natural_idx].type));
        schema_out.columns.push_back(natural.columns[natural_idx]);
    };
    if (has_left) {
        if (join.left_projection_map.empty()) {
            for (uint32_t i = 0; i < left_size_orig; i++) {
                add_col(i);
            }
        } else {
            for (auto li : join.left_projection_map) {
                add_col(static_cast<uint32_t>(li));
            }
        }
    }
    if (plan::HasRightColumns(kind)) {
        if (join.right_projection_map.empty()) {
            for (uint32_t i = 0; i < right_size_orig; i++) {
                add_col(right_offset + i);
            }
        } else {
            for (auto ri : join.right_projection_map) {
                add_col(right_offset + static_cast<uint32_t>(ri));
            }
        }
    }
    if (kind == exec::JoinKind::MARK) {
        add_col(left_size); // the marker follows the left columns
    }

    return plan_.AddOperator(joined, std::move(proj), schema_out);
}

Result<NodeId> Converter::BuildComparisonJoin(duckdb::LogicalComparisonJoin &join) {
    TRY(auto kind, JoinKindFromType(join.join_type));
    TRY(auto left, Build(*join.children[0]));
    TRY(auto right, Build(*join.children[1]));
    return BuildJoin(left, right, join, kind);
}

Result<NodeId> Converter::BuildDelimJoin(duckdb::LogicalComparisonJoin &join) {
    TRY(auto kind, JoinKindFromType(join.join_type));
    const size_t delim_idx = join.delim_flipped ? 1 : 0;
    const size_t other_idx = 1 - delim_idx;

    TRY(auto delim_side, Build(*join.children[delim_idx]));
    const Schema delim_schema = SchemaOf(delim_side);

    // duplication elimination on delim side
    std::vector<ExprNode> delim_keys;
    for (auto &e : join.duplicate_eliminated_columns) {
        TRY(auto idx, JoinKeyIndex(*e));
        delim_keys.push_back(ExprNode::Reference(idx, delim_schema.columns[idx].type));
    }
    if (delim_keys.empty()) {
        return Error("DELIM join without duplicate-eliminated columns.", ErrorKind::NotImplemented);
    }
    TRY(const NodeId delim, AddAggregate(delim_side, std::move(delim_keys), {}));
    plan_.SetEstimatedRows(delim, join.children[delim_idx]->estimated_cardinality);

    delim_stack_.push_back(delim);
    auto other_result = Build(*join.children[other_idx]);
    delim_stack_.pop_back();
    TRY(auto other_side, std::move(other_result));

    const NodeId left = join.delim_flipped ? other_side : delim_side;
    const NodeId right = join.delim_flipped ? delim_side : other_side;
    return BuildJoin(left, right, join, kind);
}

Result<NodeId> Converter::BuildCrossProduct(duckdb::LogicalCrossProduct &cp) {
    TRY(auto left, Build(*cp.children[0]));
    TRY(auto right, Build(*cp.children[1]));
    auto t = std::make_shared<exec::JoinTemplate>(std::vector<uint32_t>{}, std::vector<uint32_t>{}, SchemaOf(right),
                                                  exec::JoinKind::INNER);
    return plan_.AddJoin(left, right, std::move(t));
}

Result<NodeId> Converter::BuildMaterializedCTE(duckdb::LogicalMaterializedCTE &cte) {
    TRY(auto def, Build(*cte.children[0]));
    cte_subs_[cte.table_index.index] = def;
    auto body = Build(*cte.children[1]);
    cte_subs_.erase(cte.table_index.index);
    return body;
}

Result<NodeId> Converter::BuildSetOperation(duckdb::LogicalSetOperation &setop) {
    std::vector<NodeId> inputs;
    uint64_t estimated_total = 0;
    for (auto &child : setop.children) {
        TRY(auto in, Build(*child));
        inputs.push_back(in);
        estimated_total += child->has_estimated_cardinality ? child->estimated_cardinality : 0;
    }
    if (inputs.empty()) {
        return Error("Set operation without inputs.", ErrorKind::NotImplemented);
    }
    Schema schema = SchemaOf(inputs[0]);
    for (size_t i = 1; i < inputs.size(); i++) {
        const Schema other = SchemaOf(inputs[i]);
        if (other.columns.size() != schema.columns.size()) {
            return Error("Set operation inputs differ in their column count.", ErrorKind::InvalidInput);
        }
        for (size_t c = 0; c < other.columns.size(); c++) {
            if (!(other.columns[c].type == schema.columns[c].type)) {
                return Error("Set operation inputs differ in their column types.", ErrorKind::NotImplemented);
            }
            schema.columns[c].nullable = schema.columns[c].nullable || other.columns[c].nullable;
        }
    }

    NodeId cur;
    switch (setop.type) {
    case LogicalOperatorType::LOGICAL_UNION:
        cur = plan_.AddUnion(inputs, schema);
        break;
    case LogicalOperatorType::LOGICAL_EXCEPT:
    case LogicalOperatorType::LOGICAL_INTERSECT: {
        if (inputs.size() != 2) {
            return Error("EXCEPT / INTERSECT must have exactly two inputs.", ErrorKind::InvalidInput);
        }
        if (setop.setop_all) {
            return Error("EXCEPT ALL / INTERSECT ALL are not yet implemented.", ErrorKind::NotImplemented);
        }
        // Like DuckDB: an ANTI (EXCEPT) or SEMI (INTERSECT) join over every column, NULLs matching.
        std::vector<uint32_t> keys(schema.columns.size());
        std::iota(keys.begin(), keys.end(), 0);
        const auto kind = setop.type == LogicalOperatorType::LOGICAL_EXCEPT ? exec::JoinKind::ANTI
                                                                             : exec::JoinKind::SEMI;
        auto t = std::make_shared<exec::JoinTemplate>(keys, keys, SchemaOf(inputs[1]), kind);
        t->keys_match_null.assign(keys.size(), true);
        TRY(cur, plan_.AddJoin(inputs[0], inputs[1], std::move(t)));
        break;
    }
    default:
        return Error("Unsupported set operation '" + setop.GetName() + "'.", ErrorKind::NotImplemented);
    }

    if (!setop.setop_all) {
        TRY(cur, AddDistinct(cur, setop.has_estimated_cardinality ? setop.estimated_cardinality : estimated_total));
    }
    return cur;
}

Result<NodeId> Converter::Build(duckdb::LogicalOperator &op) {
    const size_t first_new_node = plan_.size();
    Result<NodeId> built = NodeId{};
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
            return Error("Reference to a non-materialized CTE is not supported.", ErrorKind::NotImplemented);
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
        return Error("Unsupported logical operator '" + op.GetName() + "'.", ErrorKind::NotImplemented);
    }

    TRY(auto node, std::move(built));
    // A shared node (CTE, DELIM_GET) keeps the estimate of the operator that built it.
    if (op.has_estimated_cardinality && (node >= first_new_node || !plan_[node].estimated_rows)) {
        plan_.SetEstimatedRows(node, op.estimated_cardinality);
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
        if (!name.empty()) {
            schema.columns[i].name = name;
        }
    }
}

Result<duckdb::unique_ptr<duckdb::LogicalOperator>> ExtractPlan(duckdb::Connection &con, 
        const std::string &sql) {
    // NOTE: partial_aggregate_pushdown and grouping_sets rewrite aggregates into exported aggregate
    // states (AGGREGATE_STATE columns, combine_aggr/finalize), which Plume does not support. 
    // Plume pre-aggregates itself and expands grouping sets (BuildGroupingSets) instead.
    auto disable = con.Query(
        "SET disabled_optimizers='compressed_materialization,partial_aggregate_pushdown,grouping_sets'");
    if (disable->HasError()) {
        return Error("Failed to configure optimizer: " + disable->GetError(), ErrorKind::InvalidInput);
    }
    return TryCatch([&] { return con.ExtractPlan(sql); });
}

Result<plan::LogicalPlan> ConvertPlan(duckdb::Connection &con, duckdb::LogicalOperator &root,
        const plan::PlannerConfig &config) {
    Converter converter(con, config);
    TRY(auto converted, TryCatch([&] { return converter.Convert(root); }));
    return converted;
}

} // namespace

Result<plan::LogicalPlan> BuildLogicalPlan(duckdb::Connection &con, const std::string &sql,
        const plan::PlannerConfig &config) {
    TRY(auto root, ExtractPlan(con, sql));
    return ConvertPlan(con, *root, config);
}

Result<std::unique_ptr<plan::PhysicalPlan>> BuildPhysicalPlan(duckdb::Connection &con, 
        const std::string &sql, const plan::PlannerConfig &config) {
    TRY(auto root, ExtractPlan(con, sql));
    TRY(auto logical, ConvertPlan(con, *root, config));
    TRY(auto physical, plan::PlanStatically(std::move(logical), config));
    NameOutputColumns(*root, physical->output_schema);
    return physical;
}

Result<FirstRound> PlanFirstRound(duckdb::Connection &con, const std::string &sql, const plan::PlannerConfig &config) {
    TRY(auto root, ExtractPlan(con, sql));
    FirstRound first;
    TRY(first.remaining, ConvertPlan(con, *root, config));
    Schema result = first.remaining[first.remaining.root].OutputSchema();
    NameOutputColumns(*root, result);
    TRY(first.plan, plan::PlanNext(first.remaining, config));
    first.plan->output_schema = std::move(result);
    return first;
}

} // namespace plume::parser
