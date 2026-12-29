#include "mock_runtime.hpp"
#include "abi_mock.hpp"

#include "plume/catalog/csv.hpp"
#include "plume/catalog/parquet.hpp"
#include "plume/common/serial.hpp"
#include "plume/csv/csv.hpp"
#include "plume/dandelion/composition.hpp"
#include "plume/execution/pipeline.hpp"
#include "plume/functions/csv.hpp"
#include "plume/functions/dynamic_filter.hpp"
#include "plume/functions/parquet.hpp"
#include "plume/functions/stage.hpp"
#include "plume/memory/adapter.hpp"
#include "plume/memory/allocator.hpp"
#include "plume/memory/block.hpp"
#include "plume/parquet/parquet.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/parser/keyword_helper.hpp"

#include <cstdio>
#include <fstream>
#include <functional>
#include <set>
#include <string>

namespace plume::client {

using catalog::BuildParquetStageInputs;
using catalog::DataSourceType;
using catalog::RemoteCSVDataSource;
using catalog::RemoteParquetDataSource;
using plan::LeafStage;
using plan::PhysicalPlan;
using plan::Stage;

namespace {

std::string Quote(const std::string &identifier) {
    return duckdb::SQLQuotedIdentifier::ToString(identifier);
}

std::vector<uint8_t> CopyBytes(const DataBuffer &buf) {
    return std::vector<uint8_t>(buf.data(), buf.data() + buf.size());
}

std::vector<DataBuffer> AsBuffers(const BlockSet &blocks) {
    std::vector<DataBuffer> bufs;
    bufs.reserve(blocks.size());
    for (auto &b : blocks) {
        bufs.push_back(mock::MakeBuffer(b.data(), b.size()));
    }
    return bufs;
}

// Read a whole file into memory (the runtime would fetch ranges over HTTP; the
// mock reads the local file). A "file://" URL — what a remote source stage carries
// for a fixture file — is resolved to its local path.
std::vector<uint8_t> ReadFile(const std::string &path) {
    std::string local = path.rfind("file://", 0) == 0 ? path.substr(7) : path;
    std::ifstream f(local, std::ios::binary);
    if (!f) {
        throw duckdb::InvalidInputException("Plume mock runtime: cannot open source file '%s'", local);
    }
    return std::vector<uint8_t>((std::istreambuf_iterator<char>(f)), std::istreambuf_iterator<char>());
}

// Mimic the runtime resolving an S3 GET request: parse "Range: bytes=START-END"
// into the half-open file byte range [START, END+1).
std::pair<uint64_t, uint64_t> ParseRange(const DataBuffer &req) {
    std::string s(reinterpret_cast<const char *>(req.data()), req.size());
    auto pos = s.find("bytes=");
    if (pos == std::string::npos) {
        throw duckdb::InvalidInputException("Plume mock runtime: fetch request has no Range header");
    }
    pos += 6; // strlen("bytes=")
    auto dash = s.find('-', pos);
    uint64_t start = std::stoull(s.substr(pos, dash - pos));
    uint64_t end_inclusive = std::stoull(s.substr(dash + 1));
    return {start, end_inclusive + 1};
}

// A captured abi output (ident/key/bytes), copied out before the next Reset.
struct CapturedOutput {
    std::string ident;
    size_t key = 0;
    std::vector<uint8_t> bytes;
};

std::vector<CapturedOutput> Capture(size_t set_idx) {
    std::vector<CapturedOutput> out;
    for (auto *o : mock::OutputsForSet(set_idx)) {
        out.push_back({o->ident, o->key, CopyBytes(o->buffer)});
    }
    return out;
}

// Capture output set 0 grouped by the partition index each block was tagged with
// (the AddOutput key the stage's OutputSplit assigned). At a single partition all
// blocks land under key 0.
PartitionedBlocks CaptureKeyed() {
    PartitionedBlocks parts;
    for (auto *o : mock::OutputsForSet(0)) {
        parts[static_cast<uint32_t>(o->key)].push_back(CopyBytes(o->buffer));
    }
    return parts;
}

// Append every partition's blocks from `src` onto `dst` (gathering one stage's
// invocations into its combined partitioned output).
void MergeInto(PartitionedBlocks &dst, PartitionedBlocks &&src) {
    for (auto &kv : src) {
        auto &into = dst[kv.first];
        for (auto &b : kv.second) {
            into.push_back(std::move(b));
        }
    }
}

// The blocks for partition `p` of a producer's output, or an empty set if that
// partition received no rows.
BlockSet PartitionOf(const PartitionedBlocks &parts, uint32_t p) {
    auto it = parts.find(p);
    return it == parts.end() ? BlockSet{} : it->second;
}

// Whether a producer emitted no item at all.
bool IsEmpty(const PartitionedBlocks &parts) {
    for (const auto &[p, blocks] : parts) {
        if (!blocks.empty()) {
            return false;
        }
    }
    return true;
}

} // namespace

BlockSet MockRuntime::MaterializeTable(const LeafStage &stage) {
    const Schema &schema = stage.pipeline.input_schema;
    if (schema.columns.empty()) {
        throw duckdb::InvalidInputException("Plume mock runtime: source stage has no input columns");
    }

    std::string select = "SELECT ";
    for (size_t i = 0; i < schema.columns.size(); i++) {
        if (i > 0) {
            select += ", ";
        }
        select += Quote(schema.columns[i].name);
    }
    const std::string &table = stage.scan->source->name;
    select += " FROM " + Quote(table);

    auto result = con_.Query(select);
    if (result->HasError()) {
        throw duckdb::InvalidInputException("Plume mock runtime: failed to read table '%s': %s", table,
                                            result->GetError());
    }

    memory::Allocator alloc;
    BlockSet blocks;
    while (auto chunk = result->Fetch()) {
        if (chunk->size() == 0) {
            continue;
        }
        auto block = memory::ExportChunk(schema, *chunk, alloc).unwrap();
        blocks.push_back(std::vector<uint8_t>(block.data, block.data + block.size));
        alloc.Free(block.data, block.size);
    }
    return blocks;
}

const std::vector<dandelion::DataItem> &MockRuntime::DynamicFilterOutputs(size_t stage_idx) const {
    static const std::vector<dandelion::DataItem> kNone;
    auto it = stage_dyn_filters_.find(stage_idx);
    return it == stage_dyn_filters_.end() ? kNone : it->second;
}

std::vector<size_t> MockRuntime::ExecutionOrder() const {
    const size_t n = plan_->stages.size();
    std::vector<uint8_t> state(n, 0); // 0 = unvisited, 1 = visiting, 2 = done
    std::vector<size_t> order;
    std::function<void(size_t)> visit = [&](size_t idx) {
        if (state[idx] == 2) {
            return;
        }
        if (state[idx] == 1) {
            throw duckdb::InvalidInputException("Plume mock runtime: stage %zu depends on itself", idx);
        }
        state[idx] = 1;
        const Stage &stage = *plan_->stages[idx];
        for (size_t in : stage.input_stages) {
            visit(in);
        }
        for (uint32_t src : stage.DynFilterSourceStages()) {
            visit(src);
        }
        state[idx] = 2;
        order.push_back(idx);
    };
    for (size_t i = 0; i < n; i++) {
        visit(i);
    }
    return order;
}

void MockRuntime::CaptureDynamicFilters(const Stage &stage) {
    auto &items = stage_dyn_filters_[stage.idx];
    for (auto &o : Capture(1)) {
        items.push_back({o.key, o.ident, dandelion::BinaryData(o.bytes.begin(), o.bytes.end())});
    }
}

void MockRuntime::CombineDynamicFilters(const Stage &stage) {
    auto it = stage_dyn_filters_.find(stage.idx);
    if (it == stage_dyn_filters_.end()) {
        return;
    }
    std::set<std::string> idents;
    bool several_instances = false;
    for (const auto &item : it->second) {
        several_instances |= !idents.insert(item.identifier).second;
    }
    if (!several_instances) {
        return;
    }

    mock::Reset();
    mock::SetInput(0, std::vector<DataBuffer>{});
    for (const auto &item : it->second) {
        mock::AddInput(0, mock::MakeBuffer(item.data.data(), item.data.size()), item.identifier, item.key);
    }
    auto st = fn::RunDynamicFilterCombine();
    if (st.is_error()) {
        throw duckdb::InvalidInputException("Plume mock runtime: df_combine (stage %zu) failed: %s", stage.idx,
                                            st.error().message());
    }
    it->second.clear();
    for (auto &o : Capture(0)) {
        it->second.push_back({o.key, o.ident, dandelion::BinaryData(o.bytes.begin(), o.bytes.end())});
    }
    mock::Reset();
}

void MockRuntime::FeedDynamicFilters(const std::vector<uint32_t> &source_stages) {
    if (source_stages.empty()) {
        return;
    }
    mock::SetInput(3, std::vector<DataBuffer>{});
    for (uint32_t src : source_stages) {
        for (const auto &item : DynamicFilterOutputs(src)) {
            mock::AddInput(3, mock::MakeBuffer(item.data.data(), item.data.size()), item.identifier, item.key);
        }
    }
}

uint32_t MockRuntime::ProducerPartitions(size_t stage_idx) const {
    uint32_t n = plan_->stages[stage_idx]->pipeline.output_split.partitions;
    return n < 1 ? 1 : n;
}

PartitionedBlocks MockRuntime::RunStage(const Stage &stage) {
    if (stage.IsLeaf()) {
        const auto &leaf = static_cast<const LeafStage &>(stage);
        switch (leaf.scan->source->type) {
        case plan::SourceType::REMOTE_CSV:
            return RunCsvStage(leaf);
        case plan::SourceType::REMOTE_PARQUET:
            return RunParquetStage(leaf);
        case plan::SourceType::LOCAL_TABLE:
            break; // handled by RunBlockStage below
        }
    }
    return RunBlockStage(stage);
}

// One plume_stage invocation: feed the template + this partition's input blocks,
// run the pipeline, and capture the output partitioned by the stage's OutputSplit.
PartitionedBlocks MockRuntime::InvokeBlockStage(const Stage &stage, const BlockSet &left, const BlockSet &right) {
    auto blob = plume::SerializePipeline(stage.pipeline);

    mock::Reset();
    std::vector<DataBuffer> templ;
    templ.push_back(mock::MakeBuffer(blob.data(), blob.size()));
    mock::SetInput(0, std::move(templ));
    mock::SetInput(1, AsBuffers(left));
    if (stage.LeadsWithJoin()) {
        mock::SetInput(2, AsBuffers(right));
    }

    auto status = fn::RunStage();
    if (status.is_error()) {
        throw duckdb::InvalidInputException("Plume mock runtime: stage %zu failed: %s", stage.idx,
                                            status.error().message());
    }

    CaptureDynamicFilters(stage);
    PartitionedBlocks out = CaptureKeyed();
    mock::Reset(); // releases the mock-owned output buffers; we copied what we need
    return out;
}

// LOCAL_TABLE / non-leaf: run plume_stage. A LOCAL_TABLE source reads the whole
// table in one invocation; a non-leaf stage runs one invocation per probe (left)
// partition. The build (right) side is either co-partitioned on the join key
// (same partition count as the probe side — invocation p joins probe[p] with
// build[p]) or, for a broadcast join (see Converter::BuildCrossProduct),
// single-partitioned — its one partition is then wired as an "all" edge in
// composition.cpp, reaching every probe invocation, so it is fed whole to every p.
PartitionedBlocks MockRuntime::RunBlockStage(const Stage &stage) {
    PartitionedBlocks out;

    if (stage.IsLeaf()) {
        const auto &leaf = static_cast<const LeafStage &>(stage);
        auto it = provided_table_blocks_.find(stage.idx);
        BlockSet table = (it != provided_table_blocks_.end()) ? it->second : MaterializeTable(leaf);
        if (table.empty() && !stage.RunsOnEmptyInput(0)) {
            return out; // like Dandelion: no item in a non-optional input -> no invocation
        }
        MergeInto(out, InvokeBlockStage(stage, table, {}));
        return out;
    }

    if (stage.IsUnion()) {
        // `keyed {in_0, in_1, ...}`: one invocation per partition over every input's blocks.
        const uint32_t parts = ProducerPartitions(stage.input_stages.at(0));
        bool all_empty = true;
        for (size_t src : stage.input_stages) {
            all_empty = all_empty && IsEmpty(stage_outputs_.at(src));
        }
        if (all_empty) {
            if (stage.RunsOnEmptyInput(0)) {
                MergeInto(out, InvokeBlockStage(stage, {}, {}));
            }
            return out;
        }
        for (uint32_t p = 0; p < parts; p++) {
            BlockSet in;
            for (size_t src : stage.input_stages) {
                BlockSet part = PartitionOf(stage_outputs_.at(src), p);
                in.insert(in.end(), part.begin(), part.end());
            }
            if (in.empty()) {
                continue;
            }
            MergeInto(out, InvokeBlockStage(stage, in, {}));
        }
        return out;
    }

    const PartitionedBlocks &lprod = stage_outputs_.at(stage.input_stages.at(0));
    const PartitionedBlocks *rprod =
        stage.LeadsWithJoin() ? &stage_outputs_.at(stage.input_stages.at(1)) : nullptr;
    const uint32_t parts = ProducerPartitions(stage.input_stages.at(0));
    const bool right_broadcast =
        stage.LeadsWithJoin() && ProducerPartitions(stage.input_stages.at(1)) <= 1;

    // Like Dandelion: an input without any item stops the stage unless it is bound `optional`
    // (Stage::RunsOnEmptyInput); with every input empty an optional stage runs once.
    const bool left_empty = IsEmpty(lprod);
    const bool right_empty = rprod && IsEmpty(*rprod);
    if ((left_empty && !stage.RunsOnEmptyInput(0)) || (right_empty && !stage.RunsOnEmptyInput(1))) {
        return out;
    }
    if (left_empty && (!rprod || right_empty)) {
        MergeInto(out, InvokeBlockStage(stage, {}, {}));
        return out;
    }
    for (uint32_t p = 0; p < parts; p++) {
        BlockSet left = PartitionOf(lprod, p);
        BlockSet right = rprod ? PartitionOf(*rprod, right_broadcast ? 0 : p) : BlockSet{};
        if (left.empty() && right.empty()) {
            continue;
        }
        MergeInto(out, InvokeBlockStage(stage, left, right));
    }
    return out;
}

// Resolve one client-built fetch request against the local file(s) it targets: the
// GET request line carries the url, its Range header the byte range. Reads the bytes
// the request asks for (standing in for the runtime's HTTP fetch).
std::vector<uint8_t> MockRuntime::ResolveRequest(const dandelion::DataItem &req) {
    return ResolveRequest(req.data.data(), req.data.size());
}

std::vector<uint8_t> MockRuntime::ResolveRequest(const uint8_t *data, size_t size) {
    std::string s(reinterpret_cast<const char *>(data), size);
    auto url_begin = s.find(' ') + 1;
    auto url_end = s.find(' ', url_begin);
    std::string url = s.substr(url_begin, url_end - url_begin);
    auto file = ReadFile(url);
    auto [start, end] = ParseRange(mock::MakeBuffer(data, size));
    end = std::min<uint64_t>(end, file.size());
    return std::vector<uint8_t>(file.begin() + start, file.begin() + end);
}

// CSV file source: the client precomputes the chunk infos + fetch requests
// (BuildCSVStageInputs, the former csv_prepare) -> resolve each request's byte range
// from the local file -> csv_stage (parse + run the pipeline). csv_stage itself runs
// the stage pipeline, so its output IS the stage output (partitioned per the stage's
// OutputSplit).
PartitionedBlocks MockRuntime::RunCsvStage(const LeafStage &stage) {
    auto inputs = dandelion::BuildCSVStageInputs(*stage.scan->source, *stage.scan->projection, stage.source_splits).unwrap();

    auto blob = plume::SerializePipeline(stage.pipeline);
    mock::Reset();
    std::vector<DataBuffer> templ;
    templ.push_back(mock::MakeBuffer(blob.data(), blob.size()));
    mock::SetInput(0, std::move(templ));
    for (auto &ci : inputs.chunk_info) {
        mock::AddInput(1, mock::MakeBuffer(ci.data.data(), ci.data.size()), ci.identifier, ci.key);
    }
    for (auto &req : inputs.chunk_reqs) {
        auto bytes = ResolveRequest(req);
        mock::AddInput(2, mock::MakeBuffer(bytes.data(), bytes.size()), req.identifier, req.key);
    }

    auto st = fn::RunCSVStage();
    if (st.is_error()) {
        throw duckdb::InvalidInputException("Plume mock runtime: csv_stage (stage %zu) failed: %s", stage.idx,
                                            st.error().message());
    }
    CaptureDynamicFilters(stage);
    PartitionedBlocks out = CaptureKeyed();
    mock::Reset();
    return out;
}

// Parquet file source. Without a prune-mode dynamic filter the client precomputes the region
// infos + fetch requests (BuildParquetStageInputs); with one, pq_prepare plans them per file
// from the footer once the pruning filters' producers ran (as plume_pq_prepare `by footer inner
// url`). Each request is resolved from the local file, then pq_stage decodes + runs the pipeline,
// evaluating every dynamic filter the stage consumes on the rows.
PartitionedBlocks MockRuntime::RunParquetStage(const LeafStage &stage) {
    auto src = std::static_pointer_cast<RemoteParquetDataSource>(stage.scan->data_source);
    const expr::ExprNode *pushed = stage.scan->pushed_filter.get();
    const std::vector<uint32_t> projection = stage.scan->projection ? *stage.scan->projection : std::vector<uint32_t>{};

    dandelion::DataItemVec region_info;
    dandelion::DataItemVec chunk_reqs;
    if (stage.PrunesByDynFilter()) {
        std::vector<exec::DynamicFilterProbeSpec> prune_filters;
        for (const auto &in : stage.dynamic_filter_inputs) {
            if (in.prune) {
                prune_filters.push_back({in.filter_id, in.file_column});
            }
        }
        auto cfg = dandelion::ParquetConfigFor(stage.scan->source->file_row_groups, projection, pushed,
                                             std::move(prune_filters), stage.source_splits, 1 << 10, 0);
        auto inputs = catalog::BuildParquetFooters(*src, /*page_index=*/true);
        cfg.page_index_offsets = inputs.page_index_offsets;
        cfg.page_index_sizes = inputs.page_index_sizes;
        const auto cfg_buf = SerializeToBuffer(cfg);
        for (size_t f = 0; f < inputs.footers.size(); f++) {
            const auto &footer = inputs.footers[f];
            const auto &url = inputs.urls[f];
            mock::Reset();
            mock::AddInput(0, mock::MakeBuffer(cfg_buf.data(), cfg_buf.size()), "config", 0);
            mock::AddInput(1, mock::MakeBuffer(footer.data.data(), footer.data.size()), footer.identifier, footer.key);
            mock::AddInput(2, mock::MakeBuffer(url.data.data(), url.data.size()), url.identifier, url.key);
            FeedDynamicFilters(stage.DynFilterSourceStages(/*prune_only=*/true));
            auto st = fn::RunParquetPrepare();
            if (st.is_error()) {
                throw duckdb::InvalidInputException("Plume mock runtime: pq_prepare (stage %zu) failed: %s",
                                                    stage.idx, st.error().message());
            }
            for (auto &o : Capture(0)) {
                region_info.push_back({o.key, o.ident, dandelion::BinaryData(o.bytes.begin(), o.bytes.end())});
            }
            for (auto &o : Capture(1)) {
                chunk_reqs.push_back({o.key, o.ident, dandelion::BinaryData(o.bytes.begin(), o.bytes.end())});
            }
        }
    } else {
        auto inputs = BuildParquetStageInputs(*src, projection, pushed, stage.source_splits).unwrap();
        region_info = std::move(inputs.region_info);
        chunk_reqs = std::move(inputs.chunk_reqs);
    }

    auto blob = plume::SerializePipeline(stage.pipeline);
    mock::Reset();
    std::vector<DataBuffer> templ;
    templ.push_back(mock::MakeBuffer(blob.data(), blob.size()));
    mock::SetInput(0, std::move(templ));
    mock::SetInput(1, std::vector<DataBuffer>{});
    mock::SetInput(2, std::vector<DataBuffer>{});
    for (auto &ro : region_info) {
        mock::AddInput(1, mock::MakeBuffer(ro.data.data(), ro.data.size()), ro.identifier, ro.key);
    }
    for (auto &req : chunk_reqs) {
        auto bytes = ResolveRequest(req);
        mock::AddInput(2, mock::MakeBuffer(bytes.data(), bytes.size()), req.identifier, req.key);
    }
    FeedDynamicFilters(stage.DynFilterSourceStages());

    auto st = fn::RunParquetStage();
    if (st.is_error()) {
        throw duckdb::InvalidInputException("Plume mock runtime: pq_stage (stage %zu) failed: %s", stage.idx,
                                            st.error().message());
    }
    CaptureDynamicFilters(stage);
    PartitionedBlocks out = CaptureKeyed();
    mock::Reset();
    return out;
}

void MockRuntime::RunRound(const PhysicalPlan &plan) {
    plan_ = &plan;
    stage_outputs_.clear();
    stage_dyn_filters_.clear();
    for (size_t idx : ExecutionOrder()) {
        const Stage &stage = *plan.stages[idx];
        if (stage.IsMaterialized()) {
            stage_outputs_[idx] = round_sets_.at(static_cast<const plan::MaterializedStage &>(stage).set_name);
            continue;
        }
        stage_outputs_[idx] = RunStage(stage);
        CombineDynamicFilters(stage);
    }
    for (size_t idx : plan.output_stages) {
        round_sets_[plan.OutputName(idx)] = stage_outputs_.at(idx);
    }
}

void MockRuntime::StoreOutput(size_t stage_idx, const std::string &set_name) {
    round_sets_[set_name] = stage_outputs_.at(stage_idx);
}

plan::RuntimeStats MockRuntime::StatsOf(size_t stage_idx) const {
    plan::RuntimeStats stats{0, 0};
    for (const auto &[p, blocks] : stage_outputs_.at(stage_idx)) {
        for (const auto &b : blocks) {
            stats.rows += reinterpret_cast<const memory::BlockHeader *>(b.data())->row_count;
            stats.bytes += b.size();
        }
    }
    return stats;
}

BlockSet MockRuntime::Run(const PhysicalPlan &plan, const std::unordered_map<size_t, BlockSet> &provided) {
    provided_table_blocks_ = provided;
    RunRound(plan);
    // The root gathers into a single result; flatten its partitions (the default
    // single partition is the common case) into one block set.
    BlockSet result;
    for (auto &kv : stage_outputs_.at(plan.root_idx)) {
        for (auto &b : kv.second) {
            result.push_back(std::move(b));
        }
    }
    return result;
}

} // namespace plume::client
