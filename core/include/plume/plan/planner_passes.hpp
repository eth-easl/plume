#pragma once

#include "plume/common/result.hpp"
#include "plume/plan/config.hpp"
#include "plume/plan/logical_plan.hpp"
#include "plume/plan/physical_plan.hpp"

#include <memory>
#include <vector>

namespace plume::plan {

// Merges equal subplans. First, scans of the same remote source with the same projection and 
// pushed filter, then every node equal to an earlier one modulo renames.
Result<void> ShareSubplans(LogicalPlan &plan, const PlannerConfig &cfg);

// Corrects the estimates of the nodes no round has run yet by the measured rows of the stored sets
// they read: each estimate is scaled by measured / assumed rows of its stored inputs.
void RescaleEstimates(LogicalPlan &plan);

// Places exchanges, picks partition counts and splits aggregates into partial and final phases
// where that pays off. Every node keeps its id for the node producing its output.
Result<LogicalPlan> PlanExchanges(const LogicalPlan &plan, const std::vector<NodeId> &outputs,
    const PlannerConfig &cfg);

// Lowers the subplans of `exchanged` producing `outputs` into stages, cut at the
// exchanges. `output_stages[i]` holds output i, split as its consumers in later rounds read it.
Result<std::unique_ptr<PhysicalPlan>> ToPhysicalPlan(const LogicalPlan &exchanged, const std::vector<NodeId> &outputs,
    uint32_t round, const PlannerConfig &cfg);

} // namespace plume::plan
