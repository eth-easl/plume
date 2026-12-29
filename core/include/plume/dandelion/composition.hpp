#pragma once

#include "plume/common/result.hpp"
#include "plume/dandelion/api.hpp"
#include "plume/dandelion/leaf_inputs.hpp"
#include "plume/plan/config.hpp"
#include "plume/plan/logical_plan.hpp"
#include "plume/plan/physical_plan.hpp"

#include <string>
#include <vector>

namespace plume::dandelion {

// The output set of every composition.
constexpr const char *kResultSet = "result";

// Everything needed to register + invoke a query as a dandelion composition.
struct DandelionComposition {
    std::string name;
    std::string dsl;
    DataSetVec in_sets; // in the order the composition header lists them, after the held sets
};

// The data of leaf stages only the client has.
class ClientInputs {
public:
    virtual ~ClientInputs() = default;
    virtual Result<DataItemVec> TableBlocks(const plan::ScanSource &scan) = 0;
    // `page_index`: the page indexes fetched for prune-mode dynamic filters go in front of the footers.
    virtual Result<ParquetFooters> Footers(const plan::ScanSource &scan, bool page_index) = 0;
    virtual Result<ParquetRegions> Regions(const plan::LeafStage &leaf) = 0;
};

// Generates the Dandelion composition executing `plan` assuming it runs to completion and does not 
// have a remaining logical plan that needs a planner function.
Result<DandelionComposition> WriteComposition(const std::string &name, const plan::PhysicalPlan &plan,
        const plan::PlannerConfig &config, ClientInputs *client, std::vector<std::string> held_sets = {});

// Generates the Dandelion composition executing `plan` assuming there is a remaining logical plan.
// It ends with a plume_planner call per subtree of it, each generating the subtree's composition in
// a later round, as soon as the sets the subtree reads are complete.
Result<DandelionComposition> WriteComposition(const plan::PhysicalPlan &plan, const plan::LogicalPlan &remaining,
        const plan::PlannerConfig &config, std::vector<std::string> held_sets, ClientInputs *client);

Result<std::vector<std::string>> ParseCompositionInputNames(const DandelionComposition &comp);

} // namespace plume::dandelion
