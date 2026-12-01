#pragma once

#include "plume/plan/config.hpp"
#include "plume/plan/logical_plan.hpp"

#include <string>
#include <vector>

namespace plume::plan {

// State forwarded for each iteration of the policy.
struct PlanningState {
    const LogicalPlan &plan;
    const std::vector<bool> &emitted; // per NodeId whether is already emitted
    uint32_t round;
    const PlannerConfig &config;
};

// Decides which part of the plan a planning round emits.
class AdaptivePolicy {
public:
    virtual ~AdaptivePolicy() = default;

    // Unique name identifying the policy.
    virtual std::string Name() const = 0;
    // The nodes to emit this round.
    virtual std::vector<NodeId> SelectFrontier(const PlanningState &state) const = 0;
};

// Emits the whole plan in one round (static planning).
class EmitAllPolicy : public AdaptivePolicy {
public:
    std::string Name() const override { return "emit_all"; }
    std::vector<NodeId> SelectFrontier(const PlanningState &state) const override;
};

} // namespace plume::plan
