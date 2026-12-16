#pragma once

#include "plume/common/result.hpp"
#include "plume/plan/config.hpp"
#include "plume/plan/logical_plan.hpp"

#include <memory>
#include <string>
#include <vector>

namespace plume::plan {

// Decides which part of the plan a planning round emits.
class AdaptivePolicy {
public:
    virtual ~AdaptivePolicy() = default;

    // Unique name identifying the policy.
    virtual std::string Name() const = 0;
    // The nodes to emit this round.
    virtual std::vector<NodeId> SelectFrontier(
        const LogicalPlan &plan, const PlannerConfig &config) const = 0;
};

// Emits the whole plan in one round (static planning).
class EmitAllPolicy : public AdaptivePolicy {
public:
    std::string Name() const override { return "emit_all"; }
    std::vector<NodeId> SelectFrontier(
        const LogicalPlan &plan, const PlannerConfig &config) const override;
};

// Emits one layer of blocking operators per round.
// The first round emits the scans and the streaming operators over them, every later round the 
// operators whose inputs are all materialized plus the streaming operators over them.
class ScansFirstPolicy : public AdaptivePolicy {
public:
    std::string Name() const override { return "scans_first"; }
    std::vector<NodeId> SelectFrontier(
        const LogicalPlan &plan, const PlannerConfig &config) const override;
};

Result<std::unique_ptr<AdaptivePolicy>> MakeAdaptivePolicy(const std::string &name);

} // namespace plume::plan
