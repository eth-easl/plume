#pragma once

#include "plume/common/result.hpp"
#include "plume/plan/config.hpp"
#include "plume/plan/logical_plan.hpp"
#include "plume/plan/physical_plan.hpp"

#include <memory>
#include <string>
#include <vector>

namespace plume::plan {

// Determines and lowers the next stages in a physical plan using the configured policy. 
// The first round also optimizes the logical plan.
Result<std::unique_ptr<PhysicalPlan>> PlanNext(LogicalPlan &plan, const PlannerConfig &cfg);

// A part of a remaining plan that is planned on its own, once the sets it reads are complete.
struct Subtree {
    LogicalPlan plan;
    // The set holding its result, which other subtrees read. Empty: the result of the whole plan.
    std::string result_set;
};

// Cuts what is left of `plan` after a round into subtrees that don't wait for each other's inputs,
// every subtree after those it reads. The last one computes the result of `plan`.
Result<std::vector<Subtree>> CutSubtrees(const LogicalPlan &plan, const PlannerConfig &cfg);

// Optimizes a logical plan and lowers all of it into stages in a single planning round.
Result<std::unique_ptr<PhysicalPlan>> PlanStatically(LogicalPlan plan, const PlannerConfig &cfg);

} // namespace plume::plan
