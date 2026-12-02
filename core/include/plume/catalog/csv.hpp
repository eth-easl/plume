#pragma once

#include "plume/catalog/catalog.hpp"
#include "plume/common/result.hpp"
#include "plume/csv/csv.hpp"

#include <cstdint>
#include <string>
#include <vector>

namespace plume::catalog {

struct RemoteCSVDataSource : public DataSource {
    csv::CSVOptions csv_options;
    uint64_t total_size = 0;
    std::vector<uint64_t> file_sizes;

    RemoteCSVDataSource() : DataSource(DataSourceType::REMOTE_CSV) {}
    Result<void> Resolve(const RemoteResolver &resolver) override;
};

std::shared_ptr<DataSource> CreateRemoteCSVSource(std::string name, std::vector<std::string> urls,
    csv::CSVOptions opt = {});

} // namespace plume::catalog
