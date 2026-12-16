#pragma once

#include "plume/common/result.hpp"
#include "plume/plan/config.hpp"
#include "plume/plan/logical_plan.hpp"
#include "plume/plan/physical_plan.hpp"

#include <memory>

namespace plume::plan {

// Determines and lowers the next stages in a physical plan using the configured policy. 
// The first round also optimizes the logical plan.
Result<std::unique_ptr<PhysicalPlan>> PlanNext(LogicalPlan &plan, const PlannerConfig &cfg);

// Optimizes a logical plan and lowers all of it into stages in a single planning round.
Result<std::unique_ptr<PhysicalPlan>> PlanStatically(LogicalPlan plan, const PlannerConfig &cfg);

} // namespace plume::plan
