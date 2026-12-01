#pragma once

#include "plume/common/result.hpp"
#include "plume/plan/config.hpp"
#include "plume/plan/logical_plan.hpp"
#include "plume/plan/physical_plan.hpp"

#include <memory>

namespace plume::plan {

// Merges equal subplans. First, scans of the same remote source with the same projection and 
// pushed filter, then every node equal to an earlier one modulo renames.
Result<void> ShareSubplans(LogicalPlan &plan, const PlannerConfig &cfg);

// Turns a copy of the logical plan into the round's physical graph: places exchanges, picks
// partition counts and splits aggregates into partial and final phases where that pays off.
Result<void> PlanExchanges(LogicalPlan &graph, const PlannerConfig &cfg);

// Cuts the physical graph into stages at its exchanges and lowers every operator.
Result<std::unique_ptr<PhysicalPlan>> BuildStages(const LogicalPlan &graph, const PlannerConfig &cfg);

} // namespace plume::plan
