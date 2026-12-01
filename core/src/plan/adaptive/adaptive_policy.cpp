#include "plume/plan/adaptive/adaptive_policy.hpp"

namespace plume::plan {

std::vector<NodeId> EmitAllPolicy::SelectFrontier(const PlanningState &state) const {
    std::vector<NodeId> frontier;
    for (NodeId n : state.plan.TopologicalOrder()) {
        if (!state.emitted[n]) {
            frontier.push_back(n);
        }
    }
    return frontier;
}

} // namespace plume::plan
