#pragma once

#include "plume/plan/config.hpp"
#include "plume/plan/logical_plan.hpp"
#include "plume/plan/transfer/join_graph.hpp"
#include "plume/plan/transfer/relation.hpp"

#include <vector>

namespace plume::plan {

// Every admissible predicate transfer of a plan (refers to the plan, which must outlive it).
struct DynamicFilterCandidates {
    transfer::RelationSet relations;
    transfer::JoinGraph graph;
};

DynamicFilterCandidates FindDynamicFilterCandidates(const LogicalPlan &plan);

// The candidates worth applying whose target scan and build side are in `frontier` (per NodeId).
std::vector<DynamicFilter> DecideDynamicFilters(const LogicalPlan &plan, const DynamicFilterCandidates &candidates,
                                                const std::vector<bool> &frontier, const PlannerConfig &cfg);

} // namespace plume::plan
