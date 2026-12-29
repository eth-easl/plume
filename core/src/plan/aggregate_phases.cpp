#include "aggregate_phases.hpp"

#include "plume/execution/operators/projection.hpp"

#include "duckdb/common/types/decimal.hpp"

#include <unordered_set>

namespace plume::plan {

namespace {

// Result type of DuckDB's sum over an avg argument.
ColumnType AvgSumType(const ColumnType &arg) {
    if (arg.id == TypeId::DOUBLE) {
        return ColumnType{TypeId::DOUBLE};
    }
    if (arg.id == TypeId::DECIMAL) {
        return ColumnType{TypeId::DECIMAL, duckdb::Decimal::MAX_WIDTH_DECIMAL, arg.decimal_scale};
    }
    return ColumnType{TypeId::HUGEINT};
}

Column ComputedColumn(std::string name, ColumnType type) {
    return Column{std::move(name), type, /*nullable=*/true};
}

} // namespace

bool CanSplitIntoPhases(const exec::AggregateTemplate &agg) {
    for (const auto &spec : agg.aggregates) {
        const std::string &f = spec.func_name;
        if (spec.distinct || (f != "sum" && f != "sum_no_overflow" && f != "count" && f != "count_star" &&
                              f != "min" && f != "max" && f != "avg")) {
            return false;
        }
    }
    return true;
}

Result<AggregatePhases> AddAggregatePhases(LogicalPlan &plan, NodeId a) {
    const Node original = plan[a];
    const auto &agg = original.Op<exec::AggregateTemplate>();
    const size_t num_groups = agg.group_keys.size();

    auto partial = std::make_shared<exec::AggregateTemplate>();
    partial->phase = exec::AggregatePhase::PARTIAL;
    auto final_agg = std::make_shared<exec::AggregateTemplate>();
    final_agg->phase = exec::AggregatePhase::FINAL;
    Node partial_node;
    partial_node.kind = NodeKind::AGGREGATE;
    partial_node.inputs = {original.inputs[0]};
    // The group count: what the partial rows, once measured, correct the final's estimate against.
    partial_node.estimated_rows = original.estimated_rows;
    Node final_node;
    final_node.kind = NodeKind::AGGREGATE;
    final_node.estimated_rows = original.estimated_rows;

    AggregatePhases phases;
    std::unordered_set<ColumnId> used;
    for (size_t i = 0; i < num_groups; i++) {
        const auto &g = agg.group_keys[i];
        const bool passes = g.kind == expr::ExprKind::REFERENCE && used.insert(g.ref_index).second;
        const ColumnId pid = passes ? static_cast<ColumnId>(g.ref_index) : plan.NewColumn();
        partial->group_keys.push_back(g);
        partial_node.columns.push_back({pid, original.columns[i].info});
        final_agg->group_keys.push_back(expr::ExprNode::Reference(pid, g.return_type));
        final_node.columns.push_back(original.columns[i]);
        phases.keys.push_back(pid);
    }

    const ColumnType kHugeint{TypeId::HUGEINT};
    const ColumnType kInt64{TypeId::INT64};
    const ColumnType kDouble{TypeId::DOUBLE};
    auto add_partial = [&](exec::AggregateSpec spec) {
        const ColumnId id = plan.NewColumn();
        partial_node.columns.push_back({id, ComputedColumn(spec.func_name, spec.return_type)});
        partial->aggregates.push_back(std::move(spec));
        return id;
    };
    auto add_combine = [&](const std::string &func, ColumnType type, ColumnId arg, ColumnType arg_type) {
        const ColumnId id = plan.NewColumn();
        final_node.columns.push_back({id, ComputedColumn(func, type)});
        final_agg->aggregates.push_back({func, type, {expr::ExprNode::Reference(arg, arg_type)}});
        return id;
    };

    std::vector<expr::ExprNode> finals;
    bool needs_projection = false;
    for (const auto &spec : agg.aggregates) {
        const std::string &f = spec.func_name;
        if (f == "sum" || f == "sum_no_overflow" || f == "min" || f == "max") {
            // Self-combining and type-preserving; sum_no_overflow only takes INT32/INT64-backed input.
            const ColumnId p = add_partial({f, spec.return_type, spec.arguments});
            const ColumnId c = add_combine(f == "sum_no_overflow" ? "sum" : f, spec.return_type, p,
                                           spec.return_type);
            finals.push_back(expr::ExprNode::Reference(c, spec.return_type));
        } else if (f == "count" || f == "count_star") {
            // The sum of counts widens to HUGEINT: cast back to the count's type.
            const ColumnId p = add_partial({f, spec.return_type, spec.arguments});
            const ColumnId c = add_combine("sum", kHugeint, p, spec.return_type);
            finals.push_back(expr::ExprNode::Cast(expr::ExprNode::Reference(c, kHugeint), spec.return_type, false));
            needs_projection = true;
        } else {
            // avg = sum / count, summed exactly and only divided as DOUBLE at the end.
            const ColumnType sum_type = AvgSumType(spec.arguments.at(0).return_type);
            const ColumnId ps = add_partial({"sum", sum_type, spec.arguments});
            const ColumnId pc = add_partial({"count", kInt64, spec.arguments});
            const ColumnId cs = add_combine("sum", sum_type, ps, sum_type);
            const ColumnId cc = add_combine("sum", kHugeint, pc, kInt64);
            auto num = sum_type.id == TypeId::DOUBLE
                           ? expr::ExprNode::Reference(cs, kDouble)
                           : expr::ExprNode::Cast(expr::ExprNode::Reference(cs, sum_type), kDouble, false);
            auto den = expr::ExprNode::Cast(expr::ExprNode::Reference(cc, kHugeint), kDouble, false);
            auto quotient = expr::ExprNode::Function("/", kDouble, {std::move(num), std::move(den)});
            finals.push_back(spec.return_type.id == TypeId::DOUBLE
                                 ? std::move(quotient)
                                 : expr::ExprNode::Cast(std::move(quotient), spec.return_type, false));
            needs_projection = true;
        }
    }

    if (!needs_projection) {
        // The combines produce the aggregates directly: give them the original ids.
        for (size_t i = num_groups; i < final_node.columns.size(); i++) {
            final_node.columns[i] = original.columns[i];
        }
    }

    partial_node.data = SharedOpTempl(std::move(partial));
    TRY(phases.partial, plan.AddNode(std::move(partial_node)));
    final_node.inputs = {phases.partial};
    final_node.data = SharedOpTempl(std::move(final_agg));
    TRY(phases.final, plan.AddNode(std::move(final_node)));
    phases.last = phases.final;

    if (needs_projection) {
        auto proj = std::make_shared<exec::ProjectionTemplate>();
        for (size_t i = 0; i < num_groups; i++) {
            proj->projections.push_back(
                expr::ExprNode::Reference(original.columns[i].id, original.columns[i].info.type));
        }
        for (auto &e : finals) {
            proj->projections.push_back(std::move(e));
        }
        Node finish;
        finish.kind = NodeKind::PROJECTION;
        finish.inputs = {phases.final};
        finish.columns = original.columns;
        finish.estimated_rows = original.estimated_rows;
        finish.data = SharedOpTempl(std::move(proj));
        TRY(phases.last, plan.AddNode(std::move(finish)));
    }
    return phases;
}

} // namespace plume::plan
