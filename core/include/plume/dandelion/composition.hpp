#pragma once

#include "plume/common/result.hpp"
#include "plume/dandelion/api.hpp"
#include "plume/plan/config.hpp"
#include "plume/plan/physical_plan.hpp"

#include <string>
#include <vector>

namespace duckdb {
class Connection;
} // namespace duckdb

namespace plume::dandelion {

// Everything needed to register + invoke a query as a dandelion composition.
struct DandelionComposition {
    std::string name;
    std::string dsl;
    DataSetVec in_sets;
};

Result<DandelionComposition> BuildDandelionComposition(duckdb::Connection &con,
    const plan::PhysicalPlan &plan, const std::string &name, const plan::PlannerConfig &config);

Result<std::vector<std::string>> ParseCompositionInputNames(const DandelionComposition &comp);

} // namespace plume::dandelion
