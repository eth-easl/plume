#include "plume/common/trace.hpp"
#include "plume/execution/pipeline.hpp"
#include "plume/memory/adapter.hpp"

#include <algorithm>

#include "format/plan.hpp"
#include "runner/block_stats.hpp"
#include "runner/config.hpp"
#include "runner/fetch.hpp"
#include "runner/mem_tracker.hpp"
#include "runner/stage_runner.hpp"
#include "runner/thread_pool.hpp"
#include "runner/trace_writer.hpp"

#include <chrono>
#include <sys/resource.h>
#include <cstdint>
#include <fstream>
#include <iostream>
#include <string>
#include <thread>
#include <vector>

using namespace plume;
using namespace plume::ubench;

namespace {

std::vector<uint8_t> ReadFileBytes(const std::string &path, bool &ok) {
    std::ifstream f(path, std::ios::binary);
    if (!f) {
        ok = false;
        return {};
    }
    ok = true;
    return std::vector<uint8_t>((std::istreambuf_iterator<char>(f)), std::istreambuf_iterator<char>());
}

// Rescale every shuffle stage (partitions > 1) to `n`, rewriting both the stage
// record and the OutputSplit inside its serialized pipeline template so the
// output operator actually splits into `n` partitions. Gather stages stay at 1.
Result<void> Repartition(UbPlan &plan, uint32_t n) {
    for (auto &s : plan.stages) {
        if (s.partitions <= 1) {
            continue;
        }
        s.partitions = n;
        TRY(auto templ, DeserializePipeline(s.pipeline_blob));
        templ.output_split.partitions = n;
        s.pipeline_blob = SerializePipeline(templ);
    }
    return Ok();
}

size_t TotalBytes(const BlockSet &blocks) {
    size_t t = 0;
    for (auto &b : blocks) {
        t += b.size();
    }
    return t;
}

} // namespace

int main(int argc, char **argv) {
    if (argc != 2 || (argv[1][0] == '-')) {
        std::cerr << "usage: ubench_run CONFIG.json\n";
        return 2;
    }

    auto cfg_res = RunConfig::FromJsonFile(argv[1]);
    if (cfg_res.is_error()) {
        std::cerr << "ubench_run: " << cfg_res.error().message() << "\n";
        return 2;
    }
    RunConfig cfg = std::move(cfg_res).unwrap();

    const std::string &plan_path = cfg.plan_path;
    const std::string &trace_path = cfg.trace_path;
    size_t threads = cfg.threads != 0 ? cfg.threads : std::thread::hardware_concurrency();
    size_t core_offset = cfg.core_offset;
    uint32_t repartition = cfg.repartition; // 0 = leave the plan's fan-out unchanged
    uint32_t reps = cfg.reps;
    bool quiet = cfg.quiet;
    const std::vector<std::pair<std::string, std::string>> &rewrites = cfg.rewrites;

    bool ok = false;
    auto bytes = ReadFileBytes(plan_path, ok);
    if (!ok) {
        std::cerr << "ubench_run: cannot read '" << plan_path << "'\n";
        return 1;
    }
    auto plan_res = ReadUbPlan(bytes);
    if (plan_res.is_error()) {
        std::cerr << "ubench_run: " << plan_res.error().message() << "\n";
        return 1;
    }
    UbPlan plan = std::move(plan_res).unwrap();

    if (repartition > 0) {
        auto r = Repartition(plan, repartition);
        if (r.is_error()) {
            std::cerr << "ubench_run: repartition failed: " << r.error().message() << "\n";
            return 1;
        }
    }

    if (threads == 0) {
        threads = 1;
    }
    if (cfg.track_memory) {
        if (threads != 1) {
            std::cerr << "ubench_run: track_memory with " << threads
                      << " threads: per-invocation peaks overlap and are not accurate\n";
        }
        mem::SetEnabled(true);
    }
    LocalFetcher fetch(rewrites);
    ThreadPool pool(threads, core_offset);

    if (!quiet) {
        std::cerr << "ubench_run: '" << plan.name << "' — " << plan.stages.size() << " stages, root "
                  << plan.root_stage << ", " << pool.size() << " threads\n";
    }

    BlockSet result;
    for (uint32_t rep = 0; rep < reps; rep++) {
        trace::Clear(); // keep only the final rep's events
        StageGraphRunner runner(plan, fetch, pool);
        std::map<int, StageBlockStats> block_stats;
        const bool want_stats = !cfg.block_stats_prefix.empty() && rep + 1 == reps;
        if (want_stats) {
            runner.SetBlockStats(&block_stats);
        }
        auto cpu_ms = [] {
            rusage u{};
            getrusage(RUSAGE_SELF, &u);
            return (u.ru_utime.tv_sec + u.ru_stime.tv_sec) * 1e3 + (u.ru_utime.tv_usec + u.ru_stime.tv_usec) / 1e3;
        };
        const double c0 = cpu_ms();
        auto t0 = std::chrono::steady_clock::now();
        auto res = runner.Run();
        auto t1 = std::chrono::steady_clock::now();
        if (res.is_error()) {
            std::cerr << "ubench_run: " << res.error().message() << "\n";
            return 1;
        }
        result = std::move(res).unwrap();
        double ms = std::chrono::duration<double, std::milli>(t1 - t0).count();
        if (!quiet) {
            std::cerr << "  rep " << rep << ": " << ms << " ms (cpu " << cpu_ms() - c0 << " ms), " << result.size() << " result blocks, "
                      << TotalBytes(result) << " bytes" << (want_stats ? " (with block stats)" : "") << "\n";
        }
        if (want_stats) {
            auto w = WriteBlockStats(block_stats, plan.name, cfg.block_stats_prefix, quiet);
            if (w.is_error()) {
                std::cerr << "ubench_run: " << w.error().message() << "\n";
                return 1;
            }
        }
    }

    if (!cfg.result_path.empty()) {
        // The result rows, sorted (stage outputs have no order unless the root sorts).
        std::vector<std::string> rows;
        for (auto &block : result) {
            plume::Schema schema;
            auto chunks = plume::memory::ImportBlockChunks(block.data(), block.size(), schema);
            if (chunks.is_error()) {
                std::cerr << "ubench_run: " << chunks.error().message() << "\n";
                return 1;
            }
            for (auto &chunk : chunks.unwrap()) {
                for (duckdb::idx_t r = 0; r < chunk->size(); r++) {
                    std::string row;
                    for (duckdb::idx_t c = 0; c < chunk->ColumnCount(); c++) {
                        row += (c ? "\t" : "") + chunk->GetValue(c, r).ToString();
                    }
                    rows.push_back(std::move(row));
                }
            }
        }
        std::sort(rows.begin(), rows.end());
        std::ofstream out(cfg.result_path);
        for (auto &row : rows) {
            out << row << "\n";
        }
    }

    if (!trace_path.empty()) {
        auto w = WriteTrace(plan, trace_path);
        if (w.is_error()) {
            std::cerr << "ubench_run: " << w.error().message() << "\n";
            return 1;
        }
        if (!quiet) {
            std::cerr << "ubench_run: wrote trace to " << trace_path << "\n";
        }
    }
    return 0;
}
