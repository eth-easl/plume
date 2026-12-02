#include "plume/parser/compile.hpp"

#include "plume/catalog/composition_inputs.hpp"
#include "plume/catalog/data_fetcher.hpp"
#include "plume/catalog/parquet.hpp"
#include "plume/catalog/plume_remote.hpp"
#include "plume/catalog/remote_resolver.hpp"
#include "plume/catalog/source_scan.hpp"
#include "plume/common/result.hpp"

#include "duckdb/main/connection.hpp"

#include <map>
#include <optional>
#include <set>
#include <vector>

namespace plume::parser {

using catalog::AutoFetcher;
using catalog::DetectFileSources;
using catalog::RemoteResolver;
using catalog::ResolveAndRewriteSources;
using catalog::SourceCatalog;

Result<CompiledComposition> CompileQuery(duckdb::Connection &con, SourceCatalog &catalog, 
        const std::string &sql, const std::string &name, const plan::PlannerConfig &config, 
        size_t fetcher_threads) {
    TRY(std::string detected_sql, DetectFileSources(con, sql));

    RemoteResolver resolver(AutoFetcher(), fetcher_threads);
    TRY(std::string resolved_sql, ResolveAndRewriteSources(detected_sql, catalog, resolver));

    CompiledComposition out;
    std::optional<plan::LogicalPlan> remaining;
    if (config.adaptive) {
        TRY(auto first, PlanFirstRound(con, resolved_sql, config));
        out.plan = std::move(first.plan);
        remaining = std::move(first.remaining);
        remaining->name = name;
    } else {
        TRY(out.plan, BuildPhysicalPlan(con, resolved_sql, config));
    }

    struct PageIndexRequest {
        std::set<uint32_t> key_cols;
        std::set<uint32_t> read_cols;
        bool all_cols = false;
    };
    std::map<catalog::RemoteParquetDataSource *, PageIndexRequest> page_index_requests;
    for (auto &stage : out.plan->stages) {
        if (!stage->IsLeaf() || !stage->PrunesByDynFilter()) {
            continue;
        }
        auto &leaf = static_cast<plan::LeafStage &>(*stage);
        if (leaf.scan->data_source->type != catalog::DataSourceType::REMOTE_PARQUET) {
            continue;
        }

        auto &req = page_index_requests[static_cast<catalog::RemoteParquetDataSource *>(leaf.scan->data_source.get())];
        for (const auto &in : leaf.dynamic_filter_inputs) {
            if (in.prune) {
                req.key_cols.insert(in.file_column);
            }
        }
        if (!leaf.scan->projection || leaf.scan->projection->empty()) {
            req.all_cols = true;
        } else {
            req.read_cols.insert(leaf.scan->projection->begin(), leaf.scan->projection->end());
        }
    }

    for (auto &[src, req] : page_index_requests) {
        std::vector<uint32_t> key_cols(req.key_cols.begin(), req.key_cols.end());
        std::vector<uint32_t> read_cols;
        if (!req.all_cols) {
            read_cols.assign(req.read_cols.begin(), req.read_cols.end());
        }
        src->ResolvePageIndexes(resolver, key_cols, read_cols);
    }
    TRYV(resolver.Execute());
    
    TRY(auto composition, TryCatch([&] {
        return remaining ? catalog::BuildFirstRoundComposition(con, *out.plan, *remaining, config)
                         : catalog::BuildDandelionComposition(con, *out.plan, name, config);
    }));
    TRY(out.composition, std::move(composition));
    return out;
}

} // namespace plume::parser
