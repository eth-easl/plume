#include "plume/catalog/catalog.hpp"

#include "plume/catalog/csv.hpp"
#include "plume/catalog/parquet.hpp"
#include "plume/parquet/prune.hpp"

#include <cstdlib>
#include <string>

namespace plume::catalog {

plan::SourceDescriptor Describe(const DataSource &source) {
    plan::SourceDescriptor d;
    d.name = source.name;
    d.paths = source.paths;
    d.schema = source.schema.value_or(Schema{});
    d.cardinality = source.cardinality_total;
    for (const auto &stats : source.col_stats) {
        d.distinct_counts.push_back(stats.has_distinct ? std::optional<uint64_t>(stats.distinct_count) : std::nullopt);
    }
    switch (source.type) {
    case DataSourceType::LOCAL_TABLE:
        d.type = plan::SourceType::LOCAL_TABLE;
        break;
    case DataSourceType::REMOTE_PARQUET: {
        d.type = plan::SourceType::REMOTE_PARQUET;
        const auto &parquet = static_cast<const RemoteParquetDataSource &>(source);
        for (const auto &meta : parquet.metadata) {
            d.file_row_groups.push_back(meta.row_groups.size());
        }
        if (!parquet.metadata.empty()) {
            for (uint32_t c = 0; c < parquet.metadata[0].schema.columns.size(); c++) {
                d.row_group_coverage.push_back(parquet::MeanRowGroupCoverage(parquet.metadata, c));
            }
        }
        break;
    }
    case DataSourceType::REMOTE_CSV: {
        d.type = plan::SourceType::REMOTE_CSV;
        const auto &csv = static_cast<const RemoteCSVDataSource &>(source);
        d.file_sizes = csv.file_sizes;
        d.csv_options = csv.csv_options;
        break;
    }
    }
    return d;
}

Result<size_t> SourceCatalog::Add(std::shared_ptr<DataSource> source) {
    std::string name = source->name;
    auto it = name_map_.find(source->name);
    if (it != name_map_.end()) {
        return Error("Name already taken in catalog.", ErrorKind::InvalidInput);
    }
    size_t idx = sources_.size();
    sources_.push_back(std::move(source));
    name_map_.insert({std::move(name), idx});
    return idx;
}

Result<const std::shared_ptr<DataSource>> SourceCatalog::Get(size_t source_idx) const {
    if (source_idx >= sources_.size()) {
        return Error("Invalid source index.", ErrorKind::OutOfRange);
    }
    return sources_[source_idx];
}

Result<const std::shared_ptr<DataSource>> SourceCatalog::Get(const std::string &source_name) const {
    auto it = name_map_.find(source_name);
    if (it == name_map_.end()) {
        return Error("Invalid source name.", ErrorKind::InvalidInput);
    }
    return sources_[it->second];
}

} // namespace plume::catalog
