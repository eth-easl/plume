#include "plume/plan/adaptive/adaptive_policy.hpp"

namespace plume::plan {

namespace {

// Whether a node processes rows one at a time, so it can run in its input's stage.
bool IsStreaming(NodeKind kind) {
    return kind == NodeKind::FILTER || kind == NodeKind::PROJECTION || kind == NodeKind::EXPAND;
}

bool IsMaterialized(const LogicalPlan &plan, NodeId n) {
    return plan[n].kind == NodeKind::MATERIALIZED;
}

} // namespace

std::vector<NodeId> EmitAllPolicy::SelectFrontier(const LogicalPlan &plan, const PlannerConfig &config) const {
    std::vector<NodeId> frontier;
    for (NodeId n : plan.TopologicalOrder()) {
        if (!IsMaterialized(plan, n)) {
            frontier.push_back(n);
        }
    }
    return frontier;
}

std::vector<NodeId> ScansFirstPolicy::SelectFrontier(const LogicalPlan &plan, const PlannerConfig &config) const {
    std::vector<bool> chosen(plan.size(), false);
    std::vector<NodeId> frontier;
    for (NodeId n : plan.TopologicalOrder()) {
        if (IsMaterialized(plan, n)) {
            continue;
        }
        const Node &node = plan[n];
        bool inputs_emitted = true;
        bool inputs_ready = true;
        for (NodeId in : node.inputs) {
            inputs_emitted = inputs_emitted && IsMaterialized(plan, in);
            inputs_ready = inputs_ready && (IsMaterialized(plan, in) || chosen[in]);
        }
        if (inputs_emitted || (IsStreaming(node.kind) && inputs_ready)) {
            chosen[n] = true;
            frontier.push_back(n);
        }
    }
    return frontier;
}

Result<std::unique_ptr<AdaptivePolicy>> MakeAdaptivePolicy(const std::string &name) {
    if (name == "emit_all") {
        return std::unique_ptr<AdaptivePolicy>(new EmitAllPolicy());
    }
    if (name == "scans_first") {
        return std::unique_ptr<AdaptivePolicy>(new ScansFirstPolicy());
    }
    return Error("Unknown adaptive policy '" + name + "'.", ErrorKind::InvalidInput);
}

} // namespace plume::plan
