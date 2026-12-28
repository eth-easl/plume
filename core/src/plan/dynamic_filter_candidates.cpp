#include "plume/plan/dynamic_filter_candidates.hpp"


#include <algorithm>

namespace plume::plan {

namespace {

// Whether the target column's row groups are clustered enough for a filter to prune them before
// the fetch (pq_prepare).
bool RowGroupsPrunable(const LogicalPlan &plan, const ScanColumn &target, const PlannerConfig &cfg) {
    const auto &source = *plan[target.scan].AsScan().source;
    if (source.type != SourceType::REMOTE_PARQUET || target.file_column >= source.row_group_coverage.size()) {
        return false;
    }
    const auto coverage = source.row_group_coverage[target.file_column];
    return coverage && *coverage <= cfg.dynamic_filter_max_rowgroup_coverage;
}

DynamicFilter MakeDynamicFilter(const LogicalPlan &plan, const transfer::Transfer &transfer, NodeId build,
                                ColumnId build_column, const ScanColumn &target, const PlannerConfig &cfg) {
    const ColumnType key_type = plan[build].columns[*plan[build].PositionOf(build_column)].info.type;
    const bool same_type = key_type == plan[target.scan].columns[target.scan_column].info.type;

    uint64_t bloom_bits = 0;
    if (same_type && cfg.dynamic_filter_bloom_bits_per_key > 0) {
        const auto keys = static_cast<uint64_t>(std::max(transfer.source_max_distinct, 1.0));
        bloom_bits = std::min<uint64_t>(keys * cfg.dynamic_filter_bloom_bits_per_key,
                                        cfg.dynamic_filter_max_bloom_bytes * 8);
    }

    DynamicFilter filter;
    filter.build = build;
    filter.build_column = build_column;
    filter.target = target.scan;
    filter.target_column = plan[target.scan].columns[target.scan_column].id;
    filter.target_file_column = target.file_column;
    filter.key_type = key_type;
    filter.max_values = same_type ? cfg.dynamic_filter_max_values : 0;
    filter.bloom_bits = bloom_bits;
    // Waiting for the filter before fetching only pays off if it can prune row groups.
    filter.prune = RowGroupsPrunable(plan, target, cfg) && filter.max_values > 0 &&
                   transfer.source_max_distinct <= static_cast<double>(filter.max_values);
    return filter;
}

} // namespace

DynamicFilterCandidates FindDynamicFilterCandidates(const LogicalPlan &plan) {
    auto relations = transfer::RelationSet::Discover(plan);
    auto graph = transfer::JoinGraph::Build(plan, relations);
    return DynamicFilterCandidates{std::move(relations), std::move(graph)};
}

std::vector<DynamicFilter> DecideDynamicFilters(const LogicalPlan &plan, const DynamicFilterCandidates &candidates,
                                                const std::vector<bool> &frontier, const PlannerConfig &cfg) {
    transfer::ForwardPassOptions options;
    options.max_match_fraction = cfg.dynamic_filter_max_match_fraction;
    options.max_card_fraction = cfg.dynamic_filter_selectivity_threshold;
    options.max_depth = cfg.dynamic_filter_max_chain_depth;

    std::vector<DynamicFilter> filters;
    for (const auto &transfer : candidates.graph.ForwardPass(candidates.relations, options)) {
        const auto target = candidates.relations.ScanColumnOf(transfer.edge.target);
        NodeId build = candidates.relations[transfer.edge.source.relation].top;
        ColumnId build_column = transfer.edge.source.column;
        // A rename left to a later round passes on its input's rows: build the filter there.
        while (!frontier[build] && plan.IsRename(build)) {
            const uint32_t pos = *plan[build].PositionOf(build_column);
            build = plan[build].inputs[0];
            build_column = plan[build].columns[pos].id;
        }
        if (!target || !frontier[target->scan] || !frontier[build]) {
            continue;
        }
        filters.push_back(MakeDynamicFilter(plan, transfer, build, build_column, *target, cfg));
    }
    return filters;
}

} // namespace plume::plan
