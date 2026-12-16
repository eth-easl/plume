#include "plume/catalog/composition_inputs.hpp"

#include "plume/catalog/catalog.hpp"
#include "plume/catalog/local.hpp"
#include "plume/catalog/parquet.hpp"

namespace plume::catalog {

namespace {

Result<std::shared_ptr<DataSource>> SourceOf(const std::shared_ptr<DataSource> &source, const std::string &name) {
    if (!source) {
        return Error("The catalog source of '" + name + "' is unknown.", ErrorKind::InvalidInput);
    }
    return source;
}

std::vector<uint32_t> ProjectionOf(const std::shared_ptr<std::vector<uint32_t>> &projection) {
    return projection ? *projection : std::vector<uint32_t>{};
}

} // namespace

Result<dandelion::DataItemVec> CatalogInputs::TableBlocks(const plan::ScanSource &scan) {
    TRY(auto source, SourceOf(scan.data_source, scan.source->name));
    return MaterializeTable(con_, static_cast<const LocalTableDataSource &>(*source), ProjectionOf(scan.projection),
                            scan.pushed_filter.get());
}

Result<dandelion::ParquetFooters> CatalogInputs::Footers(const plan::ScanSource &scan, bool page_index) {
    TRY(auto source, SourceOf(scan.data_source, scan.source->name));
    return BuildParquetFooters(static_cast<const RemoteParquetDataSource &>(*source), page_index);
}

Result<dandelion::ParquetRegions> CatalogInputs::Regions(const plan::LeafStage &leaf) {
    const plan::ScanSource &scan = *leaf.scan;
    TRY(auto source, SourceOf(scan.data_source, scan.source->name));
    return BuildParquetStageInputs(static_cast<const RemoteParquetDataSource &>(*source), ProjectionOf(scan.projection),
                                   scan.pushed_filter.get(), leaf.source_splits, config_.coalesce_distance,
                                   config_.max_region_bytes);
}

Result<dandelion::DandelionComposition> BuildDandelionComposition(duckdb::Connection &con,
        const plan::PhysicalPlan &plan, const std::string &name, const plan::PlannerConfig &config) {
    CatalogInputs client(con, config);
    return dandelion::WriteComposition(name, plan, config, &client);
}

Result<dandelion::DandelionComposition> BuildFirstRoundComposition(duckdb::Connection &con,
        const plan::PhysicalPlan &plan, const plan::LogicalPlan &remaining, const plan::PlannerConfig &config) {
    if (remaining.Done()) {
        return BuildDandelionComposition(con, plan, remaining.name, config);
    }
    CatalogInputs client(con, config);
    return dandelion::WriteComposition(plan, remaining, config, {}, &client);
}

} // namespace plume::catalog
