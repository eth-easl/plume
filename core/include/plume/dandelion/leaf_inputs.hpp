#pragma once

#include "plume/common/result.hpp"
#include "plume/dandelion/api.hpp"
#include "plume/execution/pipeline.hpp"
#include "plume/expression/expression.hpp"
#include "plume/parquet/parquet.hpp"
#include "plume/plan/source_descriptor.hpp"

#include <cstdint>
#include <vector>

namespace plume::dandelion {

// The pq_prepare inputs of a parquet scan.
struct ParquetFooters {
    DataItemVec footers; // per file: its page index bytes (if any), then its footer
    DataItemVec urls;
    // Per file: where its page index bytes start in the file and how many there are (empty => none).
    std::vector<int64_t> page_index_offsets;
    std::vector<uint64_t> page_index_sizes;
};

// The pq_stage region infos and fetch requests of a parquet scan.
struct ParquetRegions {
    DataItemVec region_info;
    DataItemVec chunk_reqs;
};

// The csv_stage chunk infos and fetch requests of a CSV scan.
struct CSVRegions {
    DataItemVec chunk_info;
    DataItemVec chunk_reqs;
};

// The pq_prepare config of a scan over files with `file_row_groups` row groups (without page indexes).
parquet::ParquetConfig ParquetConfigFor(const std::vector<uint64_t> &file_row_groups,
    std::vector<uint32_t> projection, const expr::ExprNode *pushed_filter,
    std::vector<exec::DynamicFilterProbeSpec> dyn_filters, uint32_t num_splits, uint64_t coalesce_distance,
    uint64_t max_region_bytes);

// The csv_stage chunk infos and fetch requests of the CSV source `src`.
Result<CSVRegions> BuildCSVStageInputs(const plan::SourceDescriptor &src, const std::vector<uint32_t> &projection,
    uint32_t num_splits = 1, uint64_t max_region_bytes = 0);

} // namespace plume::dandelion
