#include "plume/dandelion/leaf_inputs.hpp"

#include "plume/common/serial.hpp"
#include "plume/dandelion/s3.hpp"

#include <algorithm>

namespace plume::dandelion {

namespace {

Schema ProjectSchema(const Schema &full, const std::vector<uint32_t> &projection) {
    if (projection.empty()) {
        return full;
    }
    Schema out;
    out.columns.reserve(projection.size());
    for (uint32_t idx : projection) {
        out.columns.push_back(full.columns[idx]);
    }
    return out;
}

} // namespace

parquet::ParquetConfig ParquetConfigFor(const std::vector<uint64_t> &file_row_groups,
        std::vector<uint32_t> projection, const expr::ExprNode *pushed_filter,
        std::vector<exec::DynamicFilterProbeSpec> dyn_filters, uint32_t num_splits, uint64_t coalesce_distance,
        uint64_t max_region_bytes) {
    parquet::ParquetConfig cfg;
    cfg.num_splits = num_splits;
    cfg.coalesce_distance = coalesce_distance;
    cfg.max_region_size = max_region_bytes;
    cfg.projection = std::move(projection);
    if (pushed_filter) {
        cfg.has_pushed_filter = true;
        cfg.pushed_filter = *pushed_filter;
    }
    cfg.dynamic_filters = std::move(dyn_filters);
    uint64_t offset = 0;
    for (uint64_t row_groups : file_row_groups) {
        cfg.file_row_group_offsets.push_back(offset);
        offset += row_groups;
    }
    return cfg;
}

Result<CSVRegions> BuildCSVStageInputs(const plan::SourceDescriptor &src, const std::vector<uint32_t> &projection,
        uint32_t num_splits, uint64_t max_region_bytes) {
    if (src.file_sizes.size() != src.paths.size()) {
        return Error("CSV source has no resolved size for every file.", ErrorKind::InvalidInput);
    }

    uint32_t total = num_splits == 0 ? 1 : num_splits;
    const uint32_t num_files = std::max<uint32_t>(1, static_cast<uint32_t>(src.paths.size()));
    total = std::max<uint32_t>(num_files, total);
    const uint32_t base_splits = total / num_files;
    const uint32_t rounding_files = total - base_splits * num_files;

    const Schema read_schema = ProjectSchema(src.schema, projection);
    constexpr uint64_t kLineMargin = 1 << 20; // over-read per split to finish a straddling record

    CSVRegions out;
    uint64_t region_key = 0;
    for (size_t f = 0; f < src.paths.size(); f++) {
        const std::string &url = src.paths[f];
        const uint64_t total_size = src.file_sizes[f];

        uint32_t n = f < rounding_files ? base_splits + 1 : base_splits;
        // `max_region_bytes` takes precedence over `num_splits` and can force more splits than that.
        if (max_region_bytes > 0 && total_size > 0) {
            const uint64_t needed = (total_size + max_region_bytes - 1) / max_region_bytes;
            n = std::max<uint32_t>(n, static_cast<uint32_t>(std::min<uint64_t>(needed, total_size)));
        }
        n = std::max<uint32_t>(1, n);

        const uint64_t chunk = std::max<uint64_t>(1, (total_size + n - 1) / n);
        for (uint32_t i = 0; i < n; i++) {
            const uint64_t start = static_cast<uint64_t>(i) * chunk;
            if (start >= total_size) {
                break;
            }
            const uint64_t end = std::min(start + chunk, total_size);
            const uint64_t fetch_end = std::min(end + kLineMargin, total_size);
            const uint64_t key = region_key++;

            auto req = s3::CreateGetRequest(url, static_cast<int64_t>(fetch_end - start), static_cast<int64_t>(start));
            out.chunk_reqs.push_back({key, "csv_chunk", BinaryData(req.data(), req.data() + req.size())});

            csv::CSVRegionInfo region_info;
            region_info.schema = read_schema;
            region_info.options = src.csv_options;
            region_info.projection = projection;
            region_info.logical_end = end - start;
            auto info_buf = SerializeToBuffer(region_info);
            out.chunk_info.push_back({key, "chunk_info", BinaryData(info_buf.data(), info_buf.data() + info_buf.size())});
        }
    }
    return out;
}

} // namespace plume::dandelion
