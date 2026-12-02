#include "plume/catalog/csv.hpp"
#include "plume/csv/csv.hpp"

#include "plume/catalog/catalog.hpp"
#include "plume/catalog/remote_resolver.hpp"
#include "plume/common/serial.hpp"
#include "plume/dandelion/api.hpp"
#include "plume/dandelion/s3.hpp"

#include <algorithm>
#include <mutex>
#include <string>

namespace plume::catalog {

namespace {

constexpr int64_t kHeadProbe = 64 << 10; // 64 KiB — comfortably covers the header + a sample of rows.

} // namespace

Result<void> RemoteCSVDataSource::Resolve(const RemoteResolver &resolver) {
    if (schema.has_value() || !BeginResolve()) {
        return Ok();
    }

    file_sizes.assign(paths.size(), 0);
    cardinalities.assign(paths.size(), 0);
    cardinality_total = 0;
    total_size = 0;

    for (size_t i = 0; i < paths.size(); i++) {
        resolver.Add([this, &resolver, i]() -> Result<void> {
            const DataFetcher &fetch = resolver.fetcher();
            const std::string &url = paths[i];

            TRY(auto file_size, fetch.size(url));
            TRY(auto head, fetch.range(url, 0, std::min<int64_t>(static_cast<int64_t>(file_size), kHeadProbe)));

            TRY(auto file_schema, csv::SniffSchema(head.data(), head.size(), csv_options));

            // Estimate this file's row count from the average data-row byte length in the sampled head.
            size_t pos = 0;
            if (csv_options.has_header) {
                size_t line_end = 0;
                csv::SplitCSVLine(head.data(), head.size(), static_cast<char>(csv_options.delimiter), line_end);
                pos += line_end;
            }
            const size_t data_start = pos;
            size_t sampled_rows = 0;
            while (pos < head.size()) {
                size_t line_end = 0;
                csv::SplitCSVLine(head.data() + pos, head.size() - pos, static_cast<char>(csv_options.delimiter),
                                  line_end);
                if (line_end == 0) {
                    break;
                }
                pos += line_end;
                sampled_rows++;
            }
            uint64_t rows = 0;
            const size_t sampled_bytes = pos - data_start;
            if (sampled_rows > 0 && sampled_bytes > 0) {
                const double avg = static_cast<double>(sampled_bytes) / static_cast<double>(sampled_rows);
                const double data_bytes = static_cast<double>(file_size) - static_cast<double>(data_start);
                rows = static_cast<uint64_t>(std::max(1.0, data_bytes / avg));
            }

            {
                std::lock_guard<std::mutex> lock(resolve_mu_);
                if (!schema) {
                    schema = std::move(file_schema);
                }
                cardinality_total += rows;
                total_size += file_size;
            }
            file_sizes[i] = file_size;
            cardinalities[i] = rows;
            return Ok();
        });
    }

    return Ok();
}

std::shared_ptr<DataSource> CreateRemoteCSVSource(std::string name, std::vector<std::string> urls, 
        csv::CSVOptions opt) {
    auto csv_src = std::make_shared<RemoteCSVDataSource>();
    csv_src->name = std::move(name);
    csv_src->paths = std::move(urls);
    csv_src->csv_options = std::move(opt);
    return csv_src;
}

} // namespace plume::catalog
