#pragma once

#include "plume/common/result.hpp"
#include "plume/dandelion/composition.hpp"
#include "plume/plan/config.hpp"
#include "plume/plan/logical_plan.hpp"
#include "plume/plan/physical_plan.hpp"

#include <string>
#include <vector>

namespace duckdb {
class Connection;
} // namespace duckdb

namespace plume::catalog {

// Reads the leaf inputs from the scans' catalog sources and the DuckDB connection.
class CatalogInputs : public dandelion::ClientInputs {
public:
    CatalogInputs(duckdb::Connection &con, const plan::PlannerConfig &config) : con_(con), config_(config) {}

    Result<dandelion::DataItemVec> TableBlocks(const plan::ScanSource &scan) override;
    Result<dandelion::ParquetFooters> Footers(const plan::ScanSource &scan, bool page_index) override;
    Result<dandelion::ParquetRegions> Regions(const plan::LeafStage &leaf) override;

private:
    duckdb::Connection &con_;
    const plan::PlannerConfig &config_;
};

// The composition running a statically planned query.
Result<dandelion::DandelionComposition> BuildDandelionComposition(duckdb::Connection &con,
    const plan::PhysicalPlan &plan, const std::string &name, const plan::PlannerConfig &config);

// The composition named `remaining.name` running the first round (`plan`) of an adaptively planned
// query. Unless `remaining` is done, it ends with a `plume_planner` call and holds the prepared
// inputs of the scans later rounds run.
Result<dandelion::DandelionComposition> BuildFirstRoundComposition(duckdb::Connection &con,
    const plan::PhysicalPlan &plan, const plan::LogicalPlan &remaining, const plan::PlannerConfig &config);

} // namespace plume::catalog
