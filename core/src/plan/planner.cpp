#include "plume/plan/planner.hpp"

#include "plume/plan/adaptive/adaptive_policy.hpp"
#include "plume/plan/dynamic_filter_candidates.hpp"
#include "plume/plan/planner_passes.hpp"

namespace plume::plan {

namespace {

// Per NodeId: whether it is in `nodes` or an unemitted input of one.
std::vector<bool> CloseUnderInputs(const LogicalPlan &plan, const std::vector<NodeId> &nodes,
                                   const std::vector<bool> &emitted) {
    std::vector<bool> frontier(plan.size(), false);
    std::vector<NodeId> stack(nodes.begin(), nodes.end());
    while (!stack.empty()) {
        const NodeId n = stack.back();
        stack.pop_back();
        if (frontier[n] || emitted[n]) {
            continue;
        }
        frontier[n] = true;
        stack.insert(stack.end(), plan[n].inputs.begin(), plan[n].inputs.end());
    }
    return frontier;
}

} // namespace

Result<std::unique_ptr<PhysicalPlan>> PlanStatically(LogicalPlan plan, const PlannerConfig &cfg) {
    TRYV(ShareSubplans(plan, cfg));

    const std::vector<bool> emitted(plan.size(), false);
    const EmitAllPolicy policy;
    const std::vector<bool> frontier =
        CloseUnderInputs(plan, policy.SelectFrontier(PlanningState{plan, emitted, 0, cfg}), emitted);

    if (cfg.dynamic_filter) {
        const auto candidates = FindDynamicFilterCandidates(plan);
        plan.dynamic_filters = DecideDynamicFilters(plan, candidates, frontier, cfg);
    }

    LogicalPlan physical = plan;
    TRYV(PlanExchanges(physical, cfg));
    return BuildStages(physical, cfg);
}

} // namespace plume::plan
