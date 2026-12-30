#include "plume/plan/planner.hpp"

#include "plume/plan/planner_passes.hpp"

#include <algorithm>

namespace plume::plan {

namespace {

// A stored set is only waited for if it is expected this many times larger than what the subtree it
// would hold up reads. Lower, and every join of a chain is cut off, its output split fixed before its
// inputs are measured.
constexpr double kLateSetFactor = 2.0;

class SubtreeCutter {
public:
    explicit SubtreeCutter(const LogicalPlan &plan) : plan_(plan), cut_(plan.size(), false) {}

    // The nodes to cut at, every node after the ones below it. The root is not among them.
    std::vector<NodeId> Run() {
        CollectReads();
        for (NodeId n : plan_.TopologicalOrder()) {
            if (plan_[n].kind == NodeKind::JOIN || plan_[n].kind == NodeKind::UNION) {
                CutInputs(plan_[n].inputs);
            }
        }
        CutShared();

        std::vector<NodeId> cuts;
        for (NodeId n : plan_.TopologicalOrder()) {
            if (cut_[n]) {
                cuts.push_back(n);
            }
        }
        return cuts;
    }

private:
    bool IsWork(NodeId n) const { return !plan_.IsStored(n); }

    NodeId SkipRenames(NodeId n) const {
        while (plan_.IsRename(n)) {
            n = plan_[n].inputs[0];
        }
        return n;
    }

    // Estimated values of a set the running round still writes, 0 for any other node.
    double PendingSize(NodeId n) const {
        const Node &node = plan_[n];
        if (node.kind != NodeKind::MATERIALIZED || node.AsMaterialized().stats) {
            return 0;
        }
        // A scan's estimate may be on the rename above it instead of on the scan itself.
        std::optional<uint64_t> rows = node.estimated_rows;
        for (NodeId consumer : plan_.Consumers()[n]) {
            if (!rows && plan_.IsRename(consumer)) {
                rows = plan_[consumer].estimated_rows;
            }
        }
        return static_cast<double>(rows.value_or(0)) * static_cast<double>(node.columns.size());
    }

    // Per node: the nodes at or below it and the size of the largest pending set among them.
    void CollectReads() {
        below_.assign(plan_.size(), {});
        largest_pending_.assign(plan_.size(), 0);
        for (NodeId n : plan_.TopologicalOrder()) {
            below_[n].assign(plan_.size(), false);
            below_[n][n] = true;
            largest_pending_[n] = PendingSize(n);
            for (NodeId in : plan_[n].inputs) {
                for (size_t i = 0; i < plan_.size(); i++) {
                    below_[n][i] = below_[n][i] || below_[in][i];
                }
                largest_pending_[n] = std::max(largest_pending_[n], largest_pending_[in]);
            }
        }
    }

    // Cuts at the inputs that would otherwise wait for something only another input needs.
    void CutInputs(const std::vector<NodeId> &inputs) {
        for (NodeId input : inputs) {
            if (!IsWork(input)) {
                continue;
            }
            const NodeId in = SkipRenames(input);
            const bool waits = std::any_of(inputs.begin(), inputs.end(), [&](NodeId input2) {
                const NodeId other = SkipRenames(input2);
                if (below_[in][other] || below_[other][in]) {
                    return false; // one is computed on the way to the other
                }
                return IsWork(other) || PendingSize(other) >= kLateSetFactor * std::max(largest_pending_[in], 1.0);
            });
            if (waits) {
                cut_[CutPoint(input)] = true;
            }
        }
    }

    // `n`, or the node it renames if nothing else reads the rename: it folds into its reader's exchange.
    NodeId CutPoint(NodeId n) const {
        while (plan_.IsRename(n) && plan_.Consumers()[n].size() == 1) {
            n = plan_[n].inputs[0];
        }
        return n;
    }

    // Cuts at every node read by several subtrees, so it is computed once.
    void CutShared() {
        const std::vector<NodeId> &order = plan_.TopologicalOrder();
        std::vector<NodeId> subtree(plan_.size(), plan_.root);
        for (auto it = order.rbegin(); it != order.rend(); ++it) {
            const NodeId n = *it;
            if (n == plan_.root) {
                continue;
            }
            const auto &consumers = plan_.Consumers()[n];
            const NodeId first = subtree[consumers[0]];
            const bool shared =
                std::any_of(consumers.begin(), consumers.end(), [&](NodeId c) { return subtree[c] != first; });
            if (shared && IsWork(n)) {
                cut_[n] = true;
            }
            subtree[n] = cut_[n] ? n : first;
        }
    }

    const LogicalPlan &plan_;
    std::vector<bool> cut_;
    std::vector<std::vector<bool>> below_;
    std::vector<double> largest_pending_;
};

// Whether a scan is left to a later round. Its dynamic filters come from the plan around it, which has
// to be planned together with it.
bool HasScan(const LogicalPlan &plan) {
    const std::vector<NodeId> &order = plan.TopologicalOrder();
    return std::any_of(order.begin(), order.end(), [&](NodeId n) { return plan[n].kind == NodeKind::SCAN; });
}

} // namespace

Result<std::vector<Subtree>> CutSubtrees(const LogicalPlan &plan, const PlannerConfig &cfg) {
    std::vector<Subtree> subtrees;
    std::vector<NodeId> cuts;
    if (cfg.adaptive_subtrees && !plan.Done() && !HasScan(plan)) {
        cuts = SubtreeCutter(plan).Run();
    }
    if (cuts.empty()) {
        subtrees.push_back({plan, ""});
        return subtrees;
    }

    // A subtree's reader is planned before the subtree ran, and learns only the size of its result.
    // Both sides therefore agree on the result's split now: the one the reader would plan today.
    TRY(const LogicalPlan exchanged, PlanExchanges(plan, {plan.root}, cfg));
    const std::string round = "r" + std::to_string(plan.aqe_round > 0 ? plan.aqe_round - 1 : 0);
    std::vector<MaterializedInput> results;
    for (size_t i = 0; i < cuts.size(); i++) {
        const Node &node = plan[cuts[i]];
        MaterializedInput result;
        result.set_ident = "sub_" + round + "_" + std::to_string(i);
        result.assumed_rows = node.estimated_rows;
        const auto read = FindLaterRead(exchanged, cuts[i], [](NodeId) { return true; });
        if (read && read->split.partitions > 1) {
            result.partitions = read->split.partitions;
            for (uint32_t k : read->split.key_columns) {
                result.keys.push_back(node.columns[k].id);
            }
        }
        results.push_back(std::move(result));
    }

    // Each subtree is the plan below its root, with the subtrees it reads stored.
    for (size_t i = 0; i <= cuts.size(); i++) {
        const bool last = i == cuts.size();
        Subtree subtree{plan, last ? "" : results[i].set_ident};
        for (size_t j = 0; j < cuts.size(); j++) {
            if (j != i) {
                subtree.plan.Materialize(cuts[j], results[j]);
            }
        }
        if (!last) {
            subtree.plan.SetRoot(cuts[i]);
            subtree.plan.root_split = Exchange{results[i].keys, results[i].partitions};
            subtree.plan.name = plan.name + "_" + round + "s" + std::to_string(i);
        }
        subtrees.push_back(std::move(subtree));
    }
    return subtrees;
}

} // namespace plume::plan
