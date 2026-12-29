#pragma once

#include <cstdint>
#include <string>

namespace duckdb {
class Serializer;
class Deserializer;
} // namespace duckdb

namespace plume::plan {

struct PlannerConfig {
    // Enables projection pushdown into the reader, skipping columns not needed for execution.
    bool projection_pushdown = true;
    // Enables filter pushdown into the reader, letting the prepare function prune row groups.
    bool filter_pushdown = true;
    // Enables two-phase aggregation: a partial aggregate in the producing stage + a final aggregate.
    bool early_aggregation = true;
    // Enables sharing scans of the same remote source (and the subplans over them).
    bool optimize_remote_fetching = true;
    // Enables runtime dynamic filters.
    bool dynamic_filter = true;

    // Upper limit on the number of output splits produced.
    uint32_t max_splits = 1;
    // How many rows each split should get ideally.
    uint64_t target_rows_per_split = 1u << 20;
    // Upper limit on the input bytes a source region processes (0 => unlimited). Overrides max_splits.
    uint64_t max_region_bytes = 0;

    // Maximum gap to coalesce requests over.
    uint64_t coalesce_distance = 1 << 10;
    // A dynamic filter is only kept if it is estimated to keep at most this fraction of the probe
    // rows: the share of the build key's distinct values the build side keeps.
    double dynamic_filter_max_match_fraction = 0.5;
    // Without a known key domain: the build side's estimated cardinality relative to the probe side's.
    double dynamic_filter_selectivity_threshold = 0.2;
    // The probe scan waits for the filter to prune row groups (pq_prepare) only if a row group's key
    // range spans at most this fraction of the column's overall range on average.
    double dynamic_filter_max_rowgroup_coverage = 0.5;
    // Upper limit on the exact distinct build keys a dynamic filter carries (0 => no exact set).
    uint32_t dynamic_filter_max_values = 256;
    // Bloom filter bits per estimated build key (0 => no Bloom filter, 10 bits => ~1% false positives).
    uint32_t dynamic_filter_bloom_bits_per_key = 10;
    // Upper limit on a dynamic filter's Bloom filter size.
    uint64_t dynamic_filter_max_bloom_bytes = 4 << 20;
    // Upper limit on a chain of dynamic filters, each one's build side reading the next one's scan.
    uint32_t dynamic_filter_max_chain_depth = 2;

    // Adaptive query execution.
    bool adaptive = false;
    // Upper limit on the planning rounds in AQE.
    uint32_t max_planning_rounds = 16;
    // The planning policy used in AQE.
    std::string adaptive_policy = "scans_first";
    // Plans independent subtrees of the remaining plan by a planner call each, which only waits for the
    // sets it reads, instead of the whole rest at once.
    bool adaptive_subtrees = true;

    // NOTE: Only serializes what may be used in later planning rounds.
    void Serialize(duckdb::Serializer &s) const;
    static PlannerConfig Deserialize(duckdb::Deserializer &d);
};

// The number of splits for `estimated_rows` rows.
inline uint32_t SplitCount(const PlannerConfig &cfg, uint64_t estimated_rows) {
    if (cfg.max_splits <= 1 || cfg.target_rows_per_split == 0) {
        return cfg.max_splits;
    }
    uint64_t n = (estimated_rows + cfg.target_rows_per_split - 1) / cfg.target_rows_per_split;
    if (n < 1) {
        n = 1;
    }
    if (n > cfg.max_splits) {
        n = cfg.max_splits;
    }
    return static_cast<uint32_t>(n);
}

} // namespace plume::plan
