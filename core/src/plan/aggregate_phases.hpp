#pragma once

#include "plume/common/result.hpp"
#include "plume/execution/operators/aggregate.hpp"
#include "plume/plan/logical_plan.hpp"

#include <vector>

namespace plume::plan {

// Whether the aggregate can be computed as a partial aggregate per input partition followed by
// a final aggregate combining the partial results.
bool CanSplitIntoPhases(const exec::AggregateTemplate &agg);

// The nodes `AddAggregatePhases` adds.
struct AggregatePhases {
    NodeId partial;               // reads the aggregate's input
    NodeId final;                 // reads `partial` (callers may put an exchange in between)
    NodeId last;                  // computes the aggregate's columns: `final` or a finishing projection over it
    std::vector<ColumnId> keys;   // the group key columns of `partial`
};

// Adds partial aggregate -> final aggregate (-> finishing projection) computing the aggregate `a`
// (one `CanSplitIntoPhases` accepts). `a` itself is left unchanged: `Overwrite(a, last)` replaces it.
Result<AggregatePhases> AddAggregatePhases(LogicalPlan &plan, NodeId a);

} // namespace plume::plan
