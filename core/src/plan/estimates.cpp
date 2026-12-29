#include "plume/plan/planner_passes.hpp"

#include "plume/execution/operators/aggregate.hpp"
#include "plume/execution/operators/join.hpp"

#include <algorithm>
#include <cmath>
#include <limits>

namespace plume::plan {

namespace {

// How far a stored set's measured rows are from the rows its readers' estimates assume.
double MeasuredFactor(const MaterializedInput &m) {
    if (!m.stats || m.stats->rows == kUndefinedRows || !m.assumed_rows || *m.assumed_rows == 0) {
        return 1.0;
    }
    return static_cast<double>(std::max<uint64_t>(m.stats->rows, 1)) / static_cast<double>(*m.assumed_rows);
}

// The input whose rows a join's output rows follow, if only one: a join that keeps one side's rows.
std::optional<size_t> KeptSide(exec::JoinKind kind) {
    switch (kind) {
    case exec::JoinKind::SEMI:
    case exec::JoinKind::ANTI:
    case exec::JoinKind::MARK:
    case exec::JoinKind::SINGLE:
        return 0;
    case exec::JoinKind::RIGHT_SEMI:
    case exec::JoinKind::RIGHT_ANTI:
        return 1;
    default:
        return std::nullopt;
    }
}

bool IsGroupedAggregate(const Node &node) {
    return node.kind == NodeKind::AGGREGATE && !node.Op<exec::AggregateTemplate>().group_keys.empty();
}

uint64_t Scaled(uint64_t rows, double factor) {
    const double scaled = std::round(static_cast<double>(rows) * factor);
    if (scaled >= static_cast<double>(std::numeric_limits<uint64_t>::max())) {
        return std::numeric_limits<uint64_t>::max();
    }
    return std::max<uint64_t>(static_cast<uint64_t>(scaled), 1);
}

} // namespace

void RescaleEstimates(LogicalPlan &plan) {
    const std::vector<NodeId> order = plan.TopologicalOrder();
    std::vector<double> factor(plan.size(), 1.0);
    bool any = false;

    // How wrong each node's estimate is, judged by the stored sets below it.
    for (NodeId n : order) {
        const Node &node = plan[n];
        double f = 1.0;
        switch (node.kind) {
        case NodeKind::MATERIALIZED:
            f = MeasuredFactor(node.AsMaterialized());
            any |= f != 1.0;
            break;
        case NodeKind::SCAN:
            break;
        case NodeKind::JOIN: {
            const auto side = KeptSide(node.Op<exec::JoinTemplate>().kind);
            if (side) {
                f = factor[node.inputs[*side]];
                break;
            }
            // The rows follow the larger (fact) side. The smaller (dimension) side's correction only
            // raises the estimate: fewer dimension rows than estimated need not mean fewer matches,
            // because the fact keys may cover only part of it (one year of `date_dim` is 0.5% of its
            // rows but 20% of the sales). An underestimate costs serial work, an overestimate only
            // some small tasks.
            const auto rows = [&](NodeId in) { return plan[in].estimated_rows.value_or(0); };
            const NodeId left = node.inputs[0], right = node.inputs[1];
            const bool left_larger = rows(left) >= rows(right);
            const NodeId larger = left_larger ? left : right, smaller = left_larger ? right : left;
            f = factor[larger] * std::max(factor[smaller], 1.0);
            break;
        }
        case NodeKind::UNION: {
            double assumed = 0, corrected = 0;
            for (NodeId in : node.inputs) {
                if (!plan[in].estimated_rows) {
                    assumed = 0;
                    break;
                }
                assumed += static_cast<double>(*plan[in].estimated_rows);
                corrected += static_cast<double>(*plan[in].estimated_rows) * factor[in];
            }
            f = assumed > 0 ? corrected / assumed : 1.0;
            break;
        }
        case NodeKind::AGGREGATE:
            f = IsGroupedAggregate(node) ? factor[node.inputs[0]] : 1.0;
            break;
        case NodeKind::LIMIT:
        case NodeKind::TOP_N:
            break;
        default: // row-wise or row-preserving: filters, projections, windows, sorts, expands
            f = node.inputs.empty() ? 1.0 : factor[node.inputs[0]];
            break;
        }
        factor[n] = f;
    }
    if (!any) {
        return;
    }

    // Applied after all factors are known: a union's factor weighs its inputs' old estimates.
    for (NodeId n : order) {
        const Node &node = plan[n];
        if (node.kind == NodeKind::MATERIALIZED || !node.estimated_rows || factor[n] == 1.0) {
            continue;
        }
        uint64_t rows = Scaled(*node.estimated_rows, factor[n]);
        // No more groups than input rows, no more rows than the side a join keeps.
        std::optional<NodeId> bound;
        if (IsGroupedAggregate(node)) {
            bound = node.inputs[0];
        } else if (node.kind == NodeKind::JOIN) {
            if (const auto side = KeptSide(node.Op<exec::JoinTemplate>().kind)) {
                bound = node.inputs[*side];
            }
        }
        if (bound && plan[*bound].estimated_rows) {
            rows = std::min(rows, std::max<uint64_t>(*plan[*bound].estimated_rows, 1));
        }
        plan.SetEstimatedRows(n, rows);
    }

    // The readers now assume the measured rows: later rounds don't apply the same correction again.
    for (NodeId n : order) {
        const Node &node = plan[n];
        if (node.kind == NodeKind::MATERIALIZED && MeasuredFactor(node.AsMaterialized()) != 1.0) {
            MaterializedInput m = node.AsMaterialized();
            m.assumed_rows = m.stats->rows;
            plan.Materialize(n, std::move(m));
        }
    }
}

} // namespace plume::plan
