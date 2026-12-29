#pragma once

#include "plume/dandelion/api.hpp"
#include "plume/plan/logical_plan.hpp"
#include "plume/plan/physical_plan.hpp"

#include "duckdb.hpp"

#include <cstdint>
#include <map>
#include <string>
#include <unordered_map>
#include <vector>

namespace plume::client {

// Raw serialized Plume blocks (one entry per emitted block).
using BlockSet = std::vector<std::vector<uint8_t>>;

// A stage's output grouped by the partition index its OutputSplit tagged each
// block with (the union of every invocation's output). At a single partition this
// is just {0 -> all blocks}.
using PartitionedBlocks = std::map<uint32_t, BlockSet>;

class MockRuntime {
public:
    explicit MockRuntime(duckdb::Connection &con) : con_(con) {}

    // Execute the whole plan; returns the root stage's output blocks (all partitions
    // concatenated — the root gathers into a single result). `provided` supplies
    // pre-materialized blocks for LOCAL_TABLE source stages by stage index (e.g. a
    // caller that already materialized them in its own DuckDB instance); stages
    // absent from the map are materialized from `con_`.
    BlockSet Run(const plan::PhysicalPlan &plan, const std::unordered_map<size_t, BlockSet> &provided = {});

    // Runs one planning round's plan. Its output stages are kept by set name, for the
    // materialized stages of later rounds.
    void RunRound(const plan::PhysicalPlan &plan);
    // After RunRound(): keeps a stage's output under `set_name` too, as a planner call binds the result
    // of the composition it planned.
    void StoreOutput(size_t stage_idx, const std::string &set_name);
    // After RunRound(): the exact sizes of a stage's output.
    plan::RuntimeStats StatsOf(size_t stage_idx) const;

    // After Run(): a stage's output keyed by partition.
    const PartitionedBlocks &StageOutput(size_t stage_idx) const { return stage_outputs_.at(stage_idx); }
    // After Run(): the dynamic filter items (output set 1) every invocation of a stage emitted.
    const std::vector<dandelion::DataItem> &DynamicFilterOutputs(size_t stage_idx) const;

private:
    duckdb::Connection &con_;
    const plan::PhysicalPlan *plan_ = nullptr;
    std::unordered_map<size_t, PartitionedBlocks> stage_outputs_;
    // The stored outputs of earlier planning rounds by set name.
    std::unordered_map<std::string, PartitionedBlocks> round_sets_;
    std::unordered_map<size_t, BlockSet> provided_table_blocks_;
    // Per producing stage: the dynamic filter items of all its invocations (ident = filter id).
    std::unordered_map<size_t, std::vector<dandelion::DataItem>> stage_dyn_filters_;

    // The stages in an order that runs every stage after its inputs and the producers of the
    // dynamic filters it consumes (the leaf consumers are created before their producers).
    std::vector<size_t> ExecutionOrder() const;
    // Captures the current invocation's dynamic filter items (output set 1) for `stage`.
    void CaptureDynamicFilters(const plan::Stage &stage);
    // Replaces the dynamic filter items of a stage that ran as several instances by one merged
    // item per filter id, via plume_df_combine (as the composition does for parallel producers).
    void CombineDynamicFilters(const plan::Stage &stage);
    // Wires the dynamic filter items of the given producer stages as input set 3.
    void FeedDynamicFilters(const std::vector<uint32_t> &source_stages);

    // The number of output partitions a producer stage emits (>= 1).
    uint32_t ProducerPartitions(size_t stage_idx) const;

    // Materialize a base table (the stage's input_schema columns, in order) into
    // serialized Plume blocks.
    BlockSet MaterializeTable(const plan::LeafStage &stage);

    // Run one stage and return its output keyed by partition. Dispatches on the
    // leaf stage's data source: plume_stage for LOCAL_TABLE/non-leaf, or the
    // prepare+fetch+stage handshake for a CSV/parquet file source.
    PartitionedBlocks RunStage(const plan::Stage &stage);
    PartitionedBlocks RunBlockStage(const plan::Stage &stage);
    PartitionedBlocks RunCsvStage(const plan::LeafStage &stage);
    PartitionedBlocks RunParquetStage(const plan::LeafStage &stage);

    // One plume_stage invocation over a single input partition (left = primary,
    // right = join build side), returning its output keyed by partition.
    PartitionedBlocks InvokeBlockStage(const plan::Stage &stage, const BlockSet &left, const BlockSet &right);

    // Resolve a client-built byte-range fetch request against the local file it
    // targets (stands in for the runtime's HTTP fetch), returning the fetched bytes.
    std::vector<uint8_t> ResolveRequest(const dandelion::DataItem &req);
    std::vector<uint8_t> ResolveRequest(const uint8_t *data, size_t size);
};

} // namespace plume::client
