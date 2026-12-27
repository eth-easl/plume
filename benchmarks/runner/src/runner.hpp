#pragma once

#include "checksum.hpp"
#include "config.hpp"
#include "dandelion_trace.hpp"

#include "plume/catalog/catalog.hpp"
#include "plume/common/result.hpp"

#include "duckdb/main/connection.hpp"
#include "duckdb/main/database.hpp"

#include <cpr/cpr.h>

#include <chrono>
#include <cstdint>
#include <iostream>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

namespace plume::bench {

class Runner {
  public:
    explicit Runner(BenchmarkConfig config);

    Result<void> Run();

  private:
    // A compiled query invocation.
    struct Invocation {
        std::string name;                     // display name (e.g. "q6" or "q6_sf1")
        dandelion::BinaryData body;           // dandelion invocation body
        std::string composition_dsl;          // composition DSL the body was built from
        std::string sql;                      // SQL that was compiled (table placeholders resolved)
        Schema out_schema;                    // schema of the result
        int64_t planning_ms = 0;              // CompileQuery wall time
        std::vector<int64_t> latencies_ms;    // per-invocation execution latency
        size_t num_invocations = 0;

        // Indices into latencies_ms marking the start of each run after the first.
        // Empty if everything belongs to a single run.
        std::vector<size_t> run_starts;

        // Checksums to check responses for correctness if set.
        std::optional<ChecksumEntry> expected_checksum;
        size_t checksum_failures = 0;
    };

    Result<size_t> BuildInvocation(const std::string &key, const std::string &query_file, 
        const DataSource &source, const std::string &checksum_query, const std::string &checksum_scale_factor);

    Result<void> HandleResponse(size_t idx, const cpr::Response &resp, std::string *resp_string = nullptr);

    Result<void> RunSingle(const SingleConfig &sc);
    Result<void> RunThroughput(const ThroughputConfig &tc);
    Result<void> RunTrace(const TraceConfig &trc);

    void StartNextRun();

    Result<void> ExportResults();
    // Machine-readable <resultsPrefix>/runs/<runId>.json.
    Result<void> ExportJson() const;

    template <typename... Args>
    void LogDebug(Args &&...args) const {
        if (config_.debug_prints) {
            (std::cout << ... << args) << std::endl;
        }
    }
    template <typename... Args>
    void LogInfo(Args &&...args) const {
        (std::cout << ... << args) << std::endl;
    }

    // Outcome of one rps step of a throughput sweep (index == run index in Invocation::run_starts).
    struct ThroughputRun {
        double rps;
        size_t ok;
        size_t failed;
        double duration_s;
    };

    BenchmarkConfig config_;
    std::string run_id_;
    std::chrono::system_clock::time_point started_at_;
    std::chrono::system_clock::time_point finished_at_;
    std::vector<ThroughputRun> throughput_runs_;
    std::vector<Invocation> invocations_;
    std::unordered_map<std::string, size_t> by_key_; // dedup key -> invocations_ index
    std::optional<ChecksumFile> checksum_file_;      // loaded from config_.checksum_path, if set
    std::optional<DandelionTraceCollector> traces_;  // set if dandelion reported its timestamp names

    duckdb::DuckDB db_;
    duckdb::Connection con_;
    std::shared_ptr<catalog::SourceCatalog> catalog_;
};

} // namespace plume::bench
