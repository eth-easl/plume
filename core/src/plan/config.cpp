#include "plume/plan/config.hpp"

#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/serializer.hpp"

namespace plume::plan {

void PlannerConfig::Serialize(duckdb::Serializer &s) const {
    s.WriteProperty(100, "early_aggregation", early_aggregation);
    s.WriteProperty(101, "dynamic_filter", dynamic_filter);
    s.WriteProperty(102, "max_splits", max_splits);
    s.WriteProperty(103, "target_rows_per_split", target_rows_per_split);
    s.WriteProperty(104, "max_region_bytes", max_region_bytes);
    s.WriteProperty(105, "coalesce_distance", coalesce_distance);
    s.WriteProperty(106, "df_max_match_fraction", dynamic_filter_max_match_fraction);
    s.WriteProperty(107, "df_selectivity_threshold", dynamic_filter_selectivity_threshold);
    s.WriteProperty(108, "df_max_rowgroup_coverage", dynamic_filter_max_rowgroup_coverage);
    s.WriteProperty(109, "df_max_values", dynamic_filter_max_values);
    s.WriteProperty(110, "df_bloom_bits_per_key", dynamic_filter_bloom_bits_per_key);
    s.WriteProperty(111, "df_max_bloom_bytes", dynamic_filter_max_bloom_bytes);
    s.WriteProperty(112, "df_max_chain_depth", dynamic_filter_max_chain_depth);
    s.WriteProperty(113, "adaptive", adaptive);
    s.WriteProperty(114, "max_planning_rounds", max_planning_rounds);
    s.WriteProperty(115, "adaptive_policy", adaptive_policy);
    s.WritePropertyWithDefault(116, "dictionary_blocks", dictionary_blocks, false);
}

PlannerConfig PlannerConfig::Deserialize(duckdb::Deserializer &d) {
    PlannerConfig cfg;
    cfg.early_aggregation = d.ReadProperty<bool>(100, "early_aggregation");
    cfg.dynamic_filter = d.ReadProperty<bool>(101, "dynamic_filter");
    cfg.max_splits = d.ReadProperty<uint32_t>(102, "max_splits");
    cfg.target_rows_per_split = d.ReadProperty<uint64_t>(103, "target_rows_per_split");
    cfg.max_region_bytes = d.ReadProperty<uint64_t>(104, "max_region_bytes");
    cfg.coalesce_distance = d.ReadProperty<uint64_t>(105, "coalesce_distance");
    cfg.dynamic_filter_max_match_fraction = d.ReadProperty<double>(106, "df_max_match_fraction");
    cfg.dynamic_filter_selectivity_threshold = d.ReadProperty<double>(107, "df_selectivity_threshold");
    cfg.dynamic_filter_max_rowgroup_coverage = d.ReadProperty<double>(108, "df_max_rowgroup_coverage");
    cfg.dynamic_filter_max_values = d.ReadProperty<uint32_t>(109, "df_max_values");
    cfg.dynamic_filter_bloom_bits_per_key = d.ReadProperty<uint32_t>(110, "df_bloom_bits_per_key");
    cfg.dynamic_filter_max_bloom_bytes = d.ReadProperty<uint64_t>(111, "df_max_bloom_bytes");
    cfg.dynamic_filter_max_chain_depth = d.ReadProperty<uint32_t>(112, "df_max_chain_depth");
    cfg.adaptive = d.ReadProperty<bool>(113, "adaptive");
    cfg.max_planning_rounds = d.ReadProperty<uint32_t>(114, "max_planning_rounds");
    cfg.adaptive_policy = d.ReadProperty<std::string>(115, "adaptive_policy");
    cfg.dictionary_blocks = d.ReadPropertyWithExplicitDefault<bool>(116, "dictionary_blocks", false);
    return cfg;
}

} // namespace plume::plan
