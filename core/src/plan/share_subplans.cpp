#include "plume/plan/planner_passes.hpp"

#include "operator_refs.hpp"

#include "plume/execution/operators/projection.hpp"

namespace plume::plan {

namespace {

// The node a chain of renames starting at `node` reads.
NodeId ThroughRenames(const LogicalPlan &plan, NodeId node) {
    while (plan.IsRename(node)) {
        node = plan[node].inputs[0];
    }
    return node;
}

// The id a column of `node` has below any renames.
ColumnId ThroughRenames(const LogicalPlan &plan, NodeId node, ColumnId column) {
    while (plan.IsRename(node)) {
        const auto pos = plan[node].PositionOf(column);
        if (!pos) {
            break;
        }
        node = plan[node].inputs[0];
        column = plan[node].columns[*pos].id;
    }
    return column;
}

class SubplanSharing {
public:
    SubplanSharing(LogicalPlan &plan, const PlannerConfig &cfg) : plan_(plan), cfg_(cfg) {}

    Result<void> Run() {
        const std::vector<NodeId> order = plan_.TopologicalOrder();
        std::vector<NodeId> kept;
        for (NodeId n : order) {
            if (plan_[n].kind == NodeKind::SCAN && !ShareableScan(n)) {
                continue;
            }
            bool merged = false;
            for (NodeId k : kept) {
                TRY(auto equivalent, Equivalent(n, k));
                if (equivalent) {
                    TRYV(Merge(n, k));
                    merged = true;
                    break;
                }
            }
            if (!merged) {
                kept.push_back(n);
            }
        }
        return Ok();
    }

private:
    bool ShareableScan(NodeId n) const {
        return cfg_.optimize_remote_fetching && plan_[n].AsScan().source->IsRemote();
    }

    // The canonical id of a column `node` reads from one of its inputs.
    ColumnId CanonicalInputColumn(NodeId node, ColumnId column) const {
        for (NodeId in : plan_[node].inputs) {
            if (plan_[in].Outputs(column)) {
                return ThroughRenames(plan_, in, column);
            }
        }
        return column;
    }

    bool IsPassthrough(NodeId node, ColumnId column) const {
        for (NodeId in : plan_[node].inputs) {
            if (plan_[in].Outputs(column)) {
                return true;
            }
        }
        return false;
    }

    bool SameScan(const Node &a, const Node &b) const {
        const auto &sa = a.AsScan();
        const auto &sb = b.AsScan();
        const bool same_projection = sa.projection == sb.projection ||
                                     (sa.projection && sb.projection && *sa.projection == *sb.projection);
        const bool same_filter = sa.pushed_filter == sb.pushed_filter ||
                                 (sa.pushed_filter && sb.pushed_filter && sa.pushed_filter->Equals(*sb.pushed_filter));
        return sa.source == sb.source && same_projection && same_filter && a.OutputSchema().Equals(b.OutputSchema());
    }

    Result<bool> SameOperator(NodeId a, NodeId b) const {
        const Node &na = plan_[a];
        const Node &nb = plan_[b];
        if (!na.HasOp() || !nb.HasOp()) {
            return !na.HasOp() && !nb.HasOp();
        }
        auto canonical = [this](NodeId node) {
            return [this, node](uint32_t id) { return CanonicalInputColumn(node, id); };
        };
        TRY(auto ca, MappedCopy(na.Op(), canonical(a), canonical(a), canonical(a)));
        TRY(auto cb, MappedCopy(nb.Op(), canonical(b), canonical(b), canonical(b)));
        return ca->Equals(*cb);
    }

    bool SameColumns(NodeId a, NodeId b) const {
        const auto &ca = plan_[a].columns;
        const auto &cb = plan_[b].columns;
        if (ca.size() != cb.size()) {
            return false;
        }
        for (size_t i = 0; i < ca.size(); i++) {
            if (!(ca[i].info.type == cb[i].info.type)) {
                return false;
            }
            const bool pass_a = IsPassthrough(a, ca[i].id);
            if (pass_a != IsPassthrough(b, cb[i].id)) {
                return false;
            }
            if (pass_a && CanonicalInputColumn(a, ca[i].id) != CanonicalInputColumn(b, cb[i].id)) {
                return false;
            }
        }
        return true;
    }

    Result<bool> Equivalent(NodeId a, NodeId b) const {
        const Node &node_a = plan_[a];
        const Node &node_b = plan_[b];
        if (node_a.kind != node_b.kind || node_a.inputs.size() != node_b.inputs.size()) {
            return false;
        }
        if (node_a.kind == NodeKind::SCAN) {
            return SameScan(node_a, node_b);
        }
        for (size_t i = 0; i < node_a.inputs.size(); i++) {
            if (ThroughRenames(plan_, node_a.inputs[i]) != ThroughRenames(plan_, node_b.inputs[i])) {
                return false;
            }
        }
        TRY(auto same_operator, SameOperator(a, b));
        return same_operator && SameColumns(a, b);
    }

    // Replaces `duplicate` by `kept`, renamed to the duplicate's column ids if they differ.
    Result<void> Merge(NodeId duplicate, NodeId kept) {
        if (plan_[duplicate].ColumnIds() == plan_[kept].ColumnIds()) {
            plan_.ReplaceNode(duplicate, kept);
            return Ok();
        }
        Node rename;
        rename.kind = NodeKind::PROJECTION;
        rename.inputs = {kept};
        rename.columns = plan_[duplicate].columns;
        rename.estimated_rows = plan_[kept].estimated_rows;
        auto proj = std::make_shared<exec::ProjectionTemplate>();
        for (const auto &c : plan_[kept].columns) {
            proj->projections.push_back(expr::ExprNode::Reference(c.id, c.info.type));
        }
        rename.data = SharedOpTempl(std::move(proj));
        TRY(auto renamed, plan_.AddNode(std::move(rename)));
        plan_.ReplaceNode(duplicate, renamed);
        return Ok();
    }

    LogicalPlan &plan_;
    const PlannerConfig &cfg_;
};

} // namespace

Result<void> ShareSubplans(LogicalPlan &plan, const PlannerConfig &cfg) {
    return SubplanSharing(plan, cfg).Run();
}

} // namespace plume::plan
