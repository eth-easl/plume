#include "runner.hpp"
#include "trace.hpp"

#include "plume/catalog/plume_remote.hpp"
#include "plume/dandelion/api.hpp"
#include "plume/dandelion/composition.hpp"
#include "plume/parser/compile.hpp"

#include <cpr/cpr.h>
#include <nlohmann/json.hpp>

#include <unistd.h>

#include <algorithm>
#include <cctype>
#include <chrono>
#include <cstdint>
#include <cstdio>
#include <ctime>
#include <filesystem>
#include <fstream>
#include <future>
#include <numeric>
#include <random>
#include <thread>

namespace fs = std::filesystem;

namespace plume::bench {

namespace {

std::string DandelionUrl(const std::string& base_url) {
    if (base_url.back() == '/') {
        return base_url + "hot/matmul";
    }
    return base_url + "/hot/matmul";
}

bool IsIdent(const std::string &s) {
    if (s.empty() || (!std::isalpha(static_cast<unsigned char>(s[0])) && s[0] != '_')) {
        return false;
    }
    return std::all_of(s.begin(), s.end(),
                       [](unsigned char c) { return std::isalnum(c) || c == '_'; });
}

std::string Trim(const std::string &s) {
    size_t b = s.find_first_not_of(" \t\r\n");
    size_t e = s.find_last_not_of(" \t\r\n");
    return b == std::string::npos ? std::string() : s.substr(b, e - b + 1);
}

std::string SourceExpr(const std::string &table, const DataSource &source) {
    auto it = source.num_files.find(table);
    const std::string base = source.path_prefix + "/" + table + "/" + table;
    if (it == source.num_files.end() || it->second <= 1) {
        if (it != source.num_files.end() && it->second == 1) {
            return "['" + base + ".1" + source.path_suffix + "']";
        }
        return "'" + base + source.path_suffix + "'";
    }
    std::string expr = "[";
    for (uint32_t i = 0; i < it->second; i++) {
        expr += (i ? ", " : "");
        expr += "'" + base + "." + std::to_string(i + 1) + source.path_suffix + "'";
    }
    expr += "]";
    return expr;
}

std::string ResolvePlaceholders(const std::string &sql, const DataSource &source) {
    std::string out;
    out.reserve(sql.size());
    for (size_t i = 0; i < sql.size();) {
        if (sql[i] == '[') {
            size_t close = sql.find(']', i);
            if (close != std::string::npos) {
                std::string inner = Trim(sql.substr(i + 1, close - i - 1));
                if (IsIdent(inner)) {
                    out += SourceExpr(inner, source);
                    i = close + 1;
                    continue;
                }
            }
        }
        out += sql[i++];
    }
    return out;
}

std::string QueryStem(const std::string &query_file) {
    return fs::path(query_file).stem().string();
}

std::string FormatUtc(std::chrono::system_clock::time_point tp, const char *fmt) {
    std::time_t t = std::chrono::system_clock::to_time_t(tp);
    std::tm tm{};
    gmtime_r(&t, &tm);
    char buf[64];
    std::strftime(buf, sizeof(buf), fmt, &tm);
    return buf;
}

std::string Iso8601(std::chrono::system_clock::time_point tp) {
    auto ms = std::chrono::duration_cast<std::chrono::milliseconds>(tp.time_since_epoch()).count() % 1000;
    char frac[8];
    std::snprintf(frac, sizeof(frac), ".%03lldZ", static_cast<long long>(ms));
    return FormatUtc(tp, "%Y-%m-%dT%H:%M:%S") + frac;
}

// Unique, sortable run id, e.g. "20261209T141503Z-3fa9c2".
std::string MakeRunId(std::chrono::system_clock::time_point tp) {
    std::random_device rd;
    char suffix[8];
    std::snprintf(suffix, sizeof(suffix), "-%06x", rd() & 0xffffffu);
    return FormatUtc(tp, "%Y%m%dT%H%M%SZ") + suffix;
}

std::string Hostname() {
    char buf[256] = {};
    if (gethostname(buf, sizeof(buf) - 1) != 0) {
        return "";
    }
    return buf;
}

nlohmann::json PlannerConfigJson(const plan::PlannerConfig &c) {
    return {
        {"projectionPushdown", c.projection_pushdown},
        {"filterPushdown", c.filter_pushdown},
        {"preAggregate", c.early_aggregation},
        {"optimizeRemoteFetching", c.optimize_remote_fetching},
        {"dynamicFilter", c.dynamic_filter},
        {"maxSplits", c.max_splits},
        {"targetRowsPerSplit", c.target_rows_per_split},
        {"maxRegionSize", c.max_region_bytes},
        {"coalesceDistance", c.coalesce_distance},
        {"dynamicFilterMaxMatchFraction", c.dynamic_filter_max_match_fraction},
        {"dynamicFilterSelectivityThreshold", c.dynamic_filter_selectivity_threshold},
        {"dynamicFilterMaxRowgroupCoverage", c.dynamic_filter_max_rowgroup_coverage},
        {"dynamicFilterMaxValues", c.dynamic_filter_max_values},
        {"dynamicFilterBloomBitsPerKey", c.dynamic_filter_bloom_bits_per_key},
        {"dynamicFilterMaxBloomBytes", c.dynamic_filter_max_bloom_bytes},
        {"dynamicFilterMaxChainDepth", c.dynamic_filter_max_chain_depth},
        {"adaptive", c.adaptive},
        {"maxPlanningRounds", c.max_planning_rounds},
        {"adaptivePolicy", c.adaptive_policy},
        {"adaptiveSubtrees", c.adaptive_subtrees},
    };
}

} // namespace

Runner::Runner(BenchmarkConfig config) : config_(std::move(config)), db_(nullptr), con_(db_),
        catalog_(std::make_shared<catalog::SourceCatalog>()) {
    auto registry = duckdb::make_shared_ptr<catalog::PlumeRemoteInfo>();
    registry->catalog = catalog_;
    catalog::RegisterPlumeRemote(con_, std::move(registry));
}

Result<void> Runner::Run() {
    started_at_ = std::chrono::system_clock::now();
    run_id_ = MakeRunId(started_at_);
    if (!config_.checksum_path.empty()) {
        TRY(auto cf, ChecksumFile::FromJsonFile(config_.checksum_path));
        checksum_file_ = std::move(cf);
        LogInfo("Loaded checksums from '", config_.checksum_path, "'");
    }
    if (!config_.dandelion_url.empty()) {
        auto collector = DandelionTraceCollector::Init(config_.dandelion_url);
        if (collector.is_ok()) {
            traces_ = std::move(collector).unwrap();
            LogDebug("Dandelion reports ", traces_->TimestampNames().size(), " timestamps");
        } else {
            std::cerr << "warning: not collecting dandelion traces: " << collector.error().message() << "\n";
        }
    }

    Result<void> status = Ok();
    switch (config_.type) {
    case BenchmarkConfig::Type::kSingle:
        status = RunSingle(std::get<SingleConfig>(config_.bench));
        break;
    case BenchmarkConfig::Type::kThroughput:
        status = RunThroughput(std::get<ThroughputConfig>(config_.bench));
        break;
    case BenchmarkConfig::Type::kTrace:
        status = RunTrace(std::get<TraceConfig>(config_.bench));
        break;
    }
    finished_at_ = std::chrono::system_clock::now();

    TRYV(ExportResults());

    return status;
}

Result<size_t> Runner::BuildInvocation(const std::string &key, const std::string &query_file,
                                       const DataSource &source, const std::string &checksum_query,
                                       const std::string &checksum_scale_factor) {
    if (auto it = by_key_.find(key); it != by_key_.end()) {
        return it->second;
    }

    const std::string sql_path = config_.query_dir + "/" + query_file;
    std::ifstream file(sql_path);
    if (!file.is_open()) {
        return Error("Could not open query file '" + sql_path + "'.", ErrorKind::InvalidInput);
    }
    std::string sql((std::istreambuf_iterator<char>(file)), std::istreambuf_iterator<char>());
    sql = ResolvePlaceholders(sql, source);
    LogDebug(" > compiling '", key, "' from '", sql_path, "'");

    auto start = std::chrono::steady_clock::now();
    TRY(auto compiled,
        parser::CompileQuery(con_, *catalog_, sql, key, config_.planner_config, config_.fetcher_threads));
    TRY(auto body, dandelion::InvocationBody(compiled.composition, /*is_registered=*/false));

    auto now = std::chrono::steady_clock::now();
    int64_t planning_ms = std::chrono::duration_cast<std::chrono::milliseconds>(now - start).count();

    LogDebug("   compiled physical plan:\n===== PHYSICAL PLAN =====\n", 
             compiled.plan->ToString(), "===== PHYSICAL PLAN =====");
    LogDebug("   dandelion composition:\n===== DANDELION COMPOSITION =====\n", 
             compiled.composition.dsl, "===== DANDELION COMPOSITION =====");

    Invocation inv;
    inv.name = key;
    inv.body = std::move(body);
    inv.composition_dsl = std::move(compiled.composition.dsl);
    inv.sql = "-- " + key + ": " + sql_path + " (table placeholders resolved)\n" + sql;
    inv.planning_ms = planning_ms;
    if (checksum_file_) {
        inv.expected_checksum = checksum_file_->Find(checksum_query, checksum_scale_factor);
        if (!inv.expected_checksum) {
            LogDebug("   no checksum configured for '", checksum_query, "'/'", checksum_scale_factor, "'");
        }
    }
    inv.out_schema = compiled.plan->output_schema;
    size_t idx = invocations_.size();
    invocations_.push_back(std::move(inv));
    by_key_[key] = idx;
    LogDebug("   planned in ", planning_ms, " ms (body ", invocations_[idx].body.size(), " bytes)");
    return idx;
}

Result<void> Runner::HandleResponse(size_t idx, const cpr::Response &resp, std::string *resp_string) {
    if (resp.error && resp.error.code != cpr::ErrorCode::OK) {
        return Error("dandelion request failed: " + resp.error.message, ErrorKind::Generic);
    }
    if (resp.status_code < 200 || resp.status_code >= 300) {
        auto status_msg_res = dandelion::ParseStatusBody(dandelion::BinaryData(resp.text.begin(), resp.text.end()));
        const std::string status_msg = status_msg_res.is_ok() ? std::move(status_msg_res).unwrap() : resp.text;
        return Error("dandelion returned HTTP " + std::to_string(resp.status_code) + ": " + status_msg,
                     ErrorKind::Generic);
    }
    Invocation &inv = invocations_[idx];

    dandelion::BinaryData resp_body(resp.text.begin(), resp.text.end());
    std::string trace;
    if (resp_string) {
        TRY(*resp_string, dandelion::ParseAndRenderResponseBody(resp_body, inv.out_schema));
    }

    TRY(auto sets, dandelion::ParseResponseBody(resp_body, &trace));
    if (inv.expected_checksum) {
        TRY(auto actual, ComputeChecksum(sets));
        if (!(actual == *inv.expected_checksum)) {
            inv.checksum_failures++;
            return Error("checksum mismatch for '" + inv.name + "': expected " + ToString(*inv.expected_checksum) +
                         ", got " + ToString(actual), ErrorKind::Generic);
        }
    }

    inv.latencies_ms.push_back(static_cast<int64_t>(resp.elapsed * 1000.0));
    if (traces_) {
        auto status = traces_->AddTrace(inv.name, trace);
        if (status.is_error()) {
            std::cerr << "warning: dropping trace of '" << inv.name << "': " << status.error().message() << "\n";
        }
    }
    return Ok();
}

Result<void> Runner::RunSingle(const SingleConfig &sc) {
    LogInfo("Compiling queries...");
    for (const auto &qf : config_.queries) {
        const std::string stem = QueryStem(qf);
        auto idx = BuildInvocation(stem, qf, config_.source, stem, config_.scale_factor);
        if (idx.is_error()) {
            std::cerr << "error: failed to compile '" << qf << "': " << idx.error().message() << "\n";
        }
    }

    if (config_.dandelion_url.empty()) {
        LogInfo("No dandelion url set —> compiled only, skipping invocation.");
        return Ok();
    }
    for (size_t r = 0; r < sc.repetitions; r++) {
        LogInfo("Round ", (r + 1), "/", sc.repetitions);
        for (size_t idx = 0; idx < invocations_.size(); idx++) {
            std::cout << " > " << invocations_[idx].name << std::flush;
            Invocation &inv = invocations_[idx];
            inv.num_invocations++;
            cpr::Response resp = cpr::Post(
                cpr::Url{DandelionUrl(config_.dandelion_url)},
                cpr::Body{reinterpret_cast<const char *>(inv.body.data()), inv.body.size()},
                cpr::Header{{"Content-Type", "application/octet-stream"}},
                cpr::Timeout{std::chrono::milliseconds(config_.request_timeout_s * 1000)});

            std::string result_str;
            auto status = HandleResponse(idx, resp, config_.debug_prints ? &result_str : nullptr);
            if (status.is_error()) {
                std::cout << " -> ERROR: " << status.error().message() << "\n";
            } else {
                std::cout << " -> " << invocations_[idx].latencies_ms.back() << " ms\n";
                LogDebug("   Result:\n", std::move(result_str));
            }
        }
    }
    return Ok();
}

Result<void> Runner::RunThroughput(const ThroughputConfig &tc) {
    LogInfo("Compiling queries...");
    const std::string stem = QueryStem(tc.query);
    TRY(size_t idx, BuildInvocation(stem, tc.query, config_.source, stem, config_.scale_factor));
    if (config_.dandelion_url.empty()) {
        LogInfo("No dandelion url set —> compiled only, skipping invocation.");
        return Ok();
    }

    Invocation& inv = invocations_[idx];
    for (size_t rps_idx=0; rps_idx<tc.rps_values.size(); rps_idx++) {
        if (rps_idx > 0) {
            StartNextRun();
        }

        const double rps = tc.rps_values[rps_idx];
        size_t interval_ms = (size_t)(1000 / rps);
        size_t repetitions = (size_t)((rps * (double)tc.duration_s));

        LogInfo("Throughput: Firing '", inv.name, "' every ", interval_ms, " ms for ", tc.duration_s, " s");

        const std::string url = DandelionUrl(config_.dandelion_url);
        const std::string body(reinterpret_cast<const char *>(inv.body.data()),
                            inv.body.size());
        const int32_t timeout_ms = config_.request_timeout_s * 1000;
        
        std::vector<std::future<cpr::Response>> futures;
        futures.reserve(repetitions);
        auto start = std::chrono::steady_clock::now();
        auto next_interval = start;
        size_t dispatched = 0, completed = 0, ok = 0, failed = 0;
        while (completed < repetitions) {
            auto now = std::chrono::steady_clock::now();

            if (dispatched < repetitions && now >= next_interval) {
                LogDebug("   > Sending request (", (dispatched+1), "/", repetitions, ")...");

                // use standard futures so we can force immediate async execution of the request
                inv.num_invocations++;
                futures.push_back(std::async(std::launch::async, [url, body, timeout_ms]() {
                    return cpr::Post(
                        cpr::Url(url),
                        cpr::Body(body),
                        cpr::Header{{"Content-Type", "application/octet-stream"}},
                        cpr::Timeout{timeout_ms}
                    );
                }));
                dispatched++;
                next_interval += std::chrono::milliseconds(interval_ms);
                if (dispatched == repetitions) {
                    LogInfo("   > Waiting for all responses...");
                }
            }

            for (size_t i=0; i<futures.size(); i++) {
                if (futures[i].valid()) {
                    if (futures[i].wait_for(std::chrono::milliseconds(0)) == std::future_status::ready) {
                        cpr::Response resp = futures[i].get();
                        auto status = HandleResponse(idx, resp);
                        if (status.is_ok()) {
                            ok++;
                        } else {
                            LogDebug("   request failed: ", status.error().message());
                            failed++;
                        }
                        completed++;
                    }
                }
            }
            
            // quick sleep
            std::this_thread::sleep_for(std::chrono::milliseconds(2));
        }
        
        double secs = std::chrono::duration<double>(std::chrono::steady_clock::now() - start).count();
        throughput_runs_.push_back({rps, ok, failed, secs});
        LogInfo("   > completed ", ok, " ok, ", failed, " failed in ", secs, " s (", (ok / secs), " req/s successful)");
        if (ok == 0) {
            LogInfo("   > Found no successful invocation -> stopping sweep.");
            break;
        }
    }

    return Ok();
}

Result<void> Runner::RunTrace(const TraceConfig &trc) {
    LogInfo("Loading trace...");
    TRY(auto trace, LoadTrace(trc.path));
    LogInfo("Trace: ", trace.size(), " entries from '", trc.path, "'");

    LogInfo("Compiling queries...");
    std::vector<size_t> entry_idx(trace.size(), SIZE_MAX);
    for (size_t i = 0; i < trace.size(); i++) {
        const auto &e = trace[i];
        auto sf = trc.scale_factors.find(e.scale_factor);
        if (sf == trc.scale_factors.end()) {
            std::cerr << "error: trace scale factor '" << e.scale_factor << "' has no source config; skipping.\n";
            continue;
        }
        std::string key = e.query + "_" + e.scale_factor;
        auto idx = BuildInvocation(key, e.query + ".sql", sf->second, e.query, e.scale_factor);
        if (idx.is_error()) {
            std::cerr << "error: failed to compile '" << key << "': " << idx.error().message() << "\n";
            continue;
        }
        entry_idx[i] = idx.unwrap();
    }
    if (config_.dandelion_url.empty()) {
        LogInfo("No dandelion url set —> compiled only, skipping invocation.");
        return Ok();
    }

    const std::string url = DandelionUrl(config_.dandelion_url);
    const int32_t timeout_ms = config_.request_timeout_s * 1000;
    std::string results_path = config_.results_prefix + "/trace_results.csv";
    std::ofstream results(results_path, std::ios::trunc);
    results << std::fixed << std::setprecision(3);
    results << "seq,query_id,status,start_s,end_s,rel_start_s,rel_end_s,latency_s" << std::endl;
    if (trc.closed_loop) {
        LogInfo("Running trace in closed loop...");
        auto start = std::chrono::steady_clock::now();
        size_t ok = 0, failed = 0;
        for (size_t i=0; i<trace.size(); i++) {
            LogInfo(" > Sending request for ", invocations_[entry_idx[i]].name, "...");
            
            std::string body(reinterpret_cast<const char *>(invocations_[entry_idx[i]].body.data()),
                             invocations_[entry_idx[i]].body.size());
            auto now = std::chrono::steady_clock::now();
            auto start_offset_ms = std::chrono::duration_cast<std::chrono::milliseconds>(now - start).count();
            invocations_[entry_idx[i]].num_invocations++;
            cpr::Response resp = cpr::Post(
                cpr::Url{url}, cpr::Body{body},
                cpr::Header{{"Content-Type", "application/octet-stream"}},
                cpr::Timeout{timeout_ms}
            );

            auto status = HandleResponse(entry_idx[i], resp);
            results << i << "," << trace[i].query << "_" << i;
            int64_t latency_ms = 0;
            if (status.is_ok()) {
                latency_ms = invocations_[entry_idx[i]].latencies_ms.back();
                ok++;
                results << ",success,";
            } else {
                std::cerr << "     > ERROR: Failed to execute query '" << trace[i].query
                            << "': " << status.error().message() << std::endl;
                failed++;
                results << ",error,"; 
            }
            double start_s = ((double) start_offset_ms) / 1000;
            double latency_s = ((double) latency_ms) / 1000;
            results << start_s << "," << start_s + latency_s << "," << start_s << ","
                    << start_s + latency_s << "," << latency_s << std::endl;
        }
    } else { // open loop
        LogInfo("Running trace in open loop...");
        struct TraceInvocation {
            std::future<cpr::Response> future;
            size_t inv_idx;
            int64_t latency;
        };
        std::vector<TraceInvocation> pending;
        auto start = std::chrono::steady_clock::now();
        for (size_t i = 0; i < trace.size(); i++) {
            if (entry_idx[i] == SIZE_MAX) {
                continue;
            }
            auto target = start + std::chrono::milliseconds(trace[i].offset_ms);
            std::this_thread::sleep_until(target);
            std::string body(reinterpret_cast<const char *>(invocations_[entry_idx[i]].body.data()),
                             invocations_[entry_idx[i]].body.size());
            LogInfo(" > [", trace[i].offset_ms, " ms] ", invocations_[entry_idx[i]].name);
            invocations_[entry_idx[i]].num_invocations++;
            pending.push_back({std::async(std::launch::async, [url, body, timeout_ms]() {
                return cpr::Post(cpr::Url{url}, cpr::Body{body},
                                 cpr::Header{{"Content-Type", "application/octet-stream"}},
                                 cpr::Timeout{timeout_ms});
            }),
            entry_idx[i]});
        }
        LogInfo("Dispatched all ", pending.size(), " requests, awaiting completion...");

        size_t ok = 0, failed = 0;
        for (auto &p : pending) {
            cpr::Response resp = p.future.get();
            auto status = HandleResponse(p.inv_idx, resp);
            if (status.is_ok()) {
                p.latency = invocations_[p.inv_idx].latencies_ms.back();
                ok++;
                continue;
            }
            std::cerr << "     > ERROR: Failed to execute query '" << invocations_[p.inv_idx].name
                      << "': " << status.error().message() << std::endl;
            failed++;
        }
        LogInfo("Trace completed: ", ok, " ok, ", failed, " failed");

        // export trace result in useful format
        for (size_t i=0; i<trace.size(); i++) {
            results << i << "," << trace[i].query << "_" << i << ",";
            results << (pending[i].latency > 0 ? "success" : "error");
            double start_s = ((double) trace[i].offset_ms) / 1000;
            double latency_s = ((double) pending[i].latency) / 1000;
            results << "," << start_s << "," << start_s + latency_s << "," << start_s << "," 
                      << start_s + latency_s << "," << latency_s << std::endl;
        }
    }

    results.close();
    LogInfo(" > Wrote '", results_path, "'");

    return Ok();
}

void Runner::StartNextRun() {
    for (auto &inv : invocations_) {
        inv.run_starts.push_back(inv.latencies_ms.size());
    }
}

Result<void> Runner::ExportResults() {
    // Console summary (always shown).
    LogInfo("\n=== summary ===");
    std::cout << "query\tplanning_ms\truns\tmin_ms\tmean_ms\tmax_ms";
    if (checksum_file_) {
        std::cout << "\tchecksum_ok";
    }
    std::cout << "\n";
    for (const auto &inv : invocations_) {
        std::cout << inv.name << "\t" << inv.planning_ms << "\t" << inv.latencies_ms.size();
        if (!inv.latencies_ms.empty()) {
            int64_t mn = *std::min_element(inv.latencies_ms.begin(), inv.latencies_ms.end());
            int64_t mx = *std::max_element(inv.latencies_ms.begin(), inv.latencies_ms.end());
            int64_t sum = std::accumulate(inv.latencies_ms.begin(), inv.latencies_ms.end(), int64_t{0});
            std::cout << "\t" << mn << "\t" << (sum / static_cast<int64_t>(inv.latencies_ms.size())) << "\t" << mx;
        } else {
            std::cout << "\t-\t-\t-";
        }
        if (checksum_file_) {
            // latencies_ms only holds responses that arrived and passed the checksum.
            std::cout << "\t" << inv.latencies_ms.size() << "/" << inv.num_invocations;
        }
        std::cout << "\n";

        // Multiple runs (e.g. a throughput rps sweep) -> break the min/mean/max
        // down per run instead of only reporting the pooled figures above.
        if (!inv.run_starts.empty()) {
            size_t start = 0;
            for (size_t r = 0; r <= inv.run_starts.size(); r++) {
                size_t end = (r < inv.run_starts.size()) ? inv.run_starts[r] : inv.latencies_ms.size();
                std::cout << "  run " << r << "\t\t" << (end - start);
                if (end > start) {
                    int64_t mn = *std::min_element(inv.latencies_ms.begin() + start, inv.latencies_ms.begin() + end);
                    int64_t mx = *std::max_element(inv.latencies_ms.begin() + start, inv.latencies_ms.begin() + end);
                    int64_t sum = std::accumulate(inv.latencies_ms.begin() + start, inv.latencies_ms.begin() + end, int64_t{0});
                    std::cout << "\t" << mn << "\t" << (sum / static_cast<int64_t>(end - start)) << "\t" << mx;
                } else {
                    std::cout << "\t-\t-\t-";
                }
                std::cout << "\n";
                start = end;
            }
        }
    }

    if (config_.results_prefix.empty()) {
        return Ok();
    }

    std::error_code ec;
    fs::create_directories(config_.results_prefix, ec);
    if (ec) {
        return Error("Could not create results dir '" + config_.results_prefix + "': " + ec.message());
    }

    // timings.txt
    {
        std::ofstream f(config_.results_prefix + "/timings.txt", std::ios::trunc);
        for (const auto &inv : invocations_) {
            if (inv.run_starts.empty()) {
                f << "Query " << inv.name << ": ";
                for (size_t i = 0; i < inv.latencies_ms.size(); i++) {
                    f << (i ? "," : "") << inv.latencies_ms[i];
                }
                f << "\n";
                continue;
            }
            f << "Query " << inv.name << ":\n";
            size_t start = 0;
            for (size_t r = 0; r <= inv.run_starts.size(); r++) {
                size_t end = (r < inv.run_starts.size()) ? inv.run_starts[r] : inv.latencies_ms.size();
                f << "  run " << r << ": ";
                for (size_t i = start; i < end; i++) {
                    f << (i > start ? "," : "") << inv.latencies_ms[i];
                }
                f << "\n";
                start = end;
            }
        }
    }

    // planning.txt
    {
        std::ofstream f(config_.results_prefix + "/planning.txt", std::ios::trunc);
        for (const auto &inv : invocations_) {
            f << "Query " << inv.name << ": " << inv.planning_ms << "\n";
        }
    }

    LogInfo("Wrote timings.txt, planning.txt to ", config_.results_prefix);

    TRYV(ExportJson());
    LogInfo("Wrote runs/", run_id_, ".json to ", config_.results_prefix);

    // <name>.ddsl (a file per invocation containing the dandelion composition)
    for (const auto &inv : invocations_) {
        const std::string path = config_.results_prefix + "/" + inv.name + ".ddsl";
        std::ofstream f(path, std::ios::trunc);
        if (!f) {
            return Error("Could not write composition file '" + path + "'");
        }
        f << inv.composition_dsl;
    }
    LogInfo("Wrote ", invocations_.size(), " composition(s) (.ddsl) to ", config_.results_prefix);

    // <name>.sql (the SQL each composition was compiled from, for debugging and the trace dashboard)
    for (const auto &inv : invocations_) {
        const std::string path = config_.results_prefix + "/" + inv.name + ".sql";
        std::ofstream f(path, std::ios::trunc);
        if (!f) {
            return Error("Could not write query file '" + path + "'");
        }
        f << inv.sql;
        if (!inv.sql.empty() && inv.sql.back() != '\n') {
            f << '\n';
        }
    }
    LogInfo("Wrote ", invocations_.size(), " query file(s) (.sql) to ", config_.results_prefix);

    // traces.plmt.gz (only if dandelion returned traces)
    if (traces_ && !traces_->Empty()) {
        TRYV(traces_->ExportToFile(config_.results_prefix + "/traces.plmt.gz"));
        LogInfo("Wrote ", traces_->Len(), " traces to traces.plmt.gz");
    }
    return Ok();
}

Result<void> Runner::ExportJson() const {
    using nlohmann::json;

    json bench;
    switch (config_.type) {
    case BenchmarkConfig::Type::kSingle:
        bench = {{"repetitions", std::get<SingleConfig>(config_.bench).repetitions}};
        break;
    case BenchmarkConfig::Type::kThroughput: {
        const auto &tc = std::get<ThroughputConfig>(config_.bench);
        bench = {{"query", tc.query}, {"rpsValues", tc.rps_values}, {"durationSec", tc.duration_s}};
        break;
    }
    case BenchmarkConfig::Type::kTrace: {
        const auto &trc = std::get<TraceConfig>(config_.bench);
        bench = {{"path", trc.path}, {"closedLoop", trc.closed_loop}};
        break;
    }
    }

    static constexpr const char *kTypeNames[] = {"single", "throughput", "trace"};

    json invocations = json::array();
    for (const auto &inv : invocations_) {
        invocations.push_back({
            {"name", inv.name},
            {"planningMs", inv.planning_ms},
            {"numInvocations", inv.num_invocations},
            {"checksumFailures", inv.checksum_failures},
            {"hasChecksum", inv.expected_checksum.has_value()},
            {"latenciesMs", inv.latencies_ms},
            {"runStarts", inv.run_starts},
        });
    }

    json throughput_runs = json::array();
    for (const auto &tr : throughput_runs_) {
        throughput_runs.push_back(
            {{"rps", tr.rps}, {"ok", tr.ok}, {"failed", tr.failed}, {"durationS", tr.duration_s}});
    }

    json out = {
        {"schemaVersion", 1},
        {"runId", run_id_},
        {"startedAt", Iso8601(started_at_)},
        {"finishedAt", Iso8601(finished_at_)},
        {"host", Hostname()},
        {"configPath", config_.config_path},
        {"configName", fs::path(config_.config_path).stem().string()},
        {"suite", config_.suite},
        {"tag", config_.run_tag},
        {"benchmarkType", kTypeNames[static_cast<int>(config_.type)]},
        {"scaleFactor", config_.scale_factor},
        {"dandelionUrl", config_.dandelion_url},
        {"resultsPrefix", config_.results_prefix},
        {"plannerConfig", PlannerConfigJson(config_.planner_config)},
        {"benchmarkConfig", std::move(bench)},
        {"invocations", std::move(invocations)},
        {"throughputRuns", std::move(throughput_runs)},
    };

    // One file per run, so later runs into the same resultsPrefix don't overwrite it. Written to a
    // temp file and renamed so a concurrent ingester (ingest.py --watch) never sees a partial file.
    const fs::path dir = fs::path(config_.results_prefix) / "runs";
    std::error_code ec;
    fs::create_directories(dir, ec);
    if (ec) {
        return Error("Could not create '" + dir.string() + "': " + ec.message());
    }
    const fs::path path = dir / (run_id_ + ".json");
    const fs::path tmp = dir / ("." + run_id_ + ".json.tmp");
    {
        std::ofstream f(tmp, std::ios::trunc);
        if (!f) {
            return Error("Could not write '" + tmp.string() + "'");
        }
        f << out.dump(2) << "\n";
        if (!f.flush()) {
            return Error("Could not write '" + tmp.string() + "'");
        }
    }
    fs::rename(tmp, path, ec);
    if (ec) {
        return Error("Could not rename '" + tmp.string() + "' to '" + path.string() + "': " + ec.message());
    }
    return Ok();
}

} // namespace plume::bench
