#include "plume/dandelion/composition.hpp"

#include "plume/common/serial.hpp"
#include "plume/dandelion/dsl.hpp"
#include "plume/execution/operators/join.hpp"
#include "plume/parquet/parquet.hpp"

namespace plume::dandelion {

using plan::LeafStage;
using plan::PhysicalPlan;
using plan::PlannerConfig;
using plan::SourceType;
using plan::Stage;

namespace {

constexpr const char *kSettingsVar = "plcfg";
constexpr const char *kPlanVar = "plan";

std::string StageTemplVar(size_t stage) { return "st_" + std::to_string(stage); }
std::string RemoteInfoVar(size_t stage) { return "info_" + std::to_string(stage); }
std::string RemoteReqVar(size_t stage) { return "req_" + std::to_string(stage); }
std::string RemoteDataVar(size_t stage) { return "data_" + std::to_string(stage); }
std::string DynFilterVar(size_t stage) { return "dfltr_" + std::to_string(stage); }
std::string CombinedDynFilterVar(size_t stage) { return "dfltrc_" + std::to_string(stage); }
std::string TableVar(uint32_t scan_id) { return "tin_" + std::to_string(scan_id); }
std::string FooterVar(uint32_t scan_id) { return "ftr_" + std::to_string(scan_id); }
std::string UrlVar(uint32_t scan_id) { return "url_" + std::to_string(scan_id); }

// The sets the client prepares for a scan that runs in a later planning round.
std::vector<std::string> PreparedSetNames(const plan::ScanSource &scan) {
    switch (scan.source->type) {
    case plan::SourceType::LOCAL_TABLE:
        return {TableVar(scan.id)};
    case plan::SourceType::REMOTE_PARQUET:
        return {FooterVar(scan.id), UrlVar(scan.id)};
    case plan::SourceType::REMOTE_CSV:
        return {};
    }
    return {};
}

// The sets the rest of `plan` reads: materialized outputs and the prepared sets of its scans.
std::vector<std::string> HeldSets(const plan::LogicalPlan &plan) {
    std::vector<std::string> sets;
    for (plan::NodeId n : plan.TopologicalOrder()) {
        const plan::Node &node = plan[n];
        if (node.kind == plan::NodeKind::MATERIALIZED) {
            sets.push_back(node.AsMaterialized().set_ident);
        } else if (node.kind == plan::NodeKind::SCAN) {
            for (auto &name : PreparedSetNames(node.AsScan())) {
                sets.push_back(std::move(name));
            }
        }
    }
    return sets;
}

bool MayExecuteParallel(const PhysicalPlan &plan, const Stage &stage, const PlannerConfig &config) {
    if (stage.IsLeaf()) {
        const auto &leaf = static_cast<const LeafStage &>(stage);
        switch (leaf.scan->source->type) {
        case SourceType::LOCAL_TABLE:
            return false; // every materialized block has key 0 -> a single keyed instance
        case SourceType::REMOTE_PARQUET:
        case SourceType::REMOTE_CSV:
            // one instance per region (at least one per file, max_region_bytes can add more).
            return leaf.source_splits > 1 || leaf.scan->source->paths.size() > 1 || config.max_region_bytes > 0;
        }
        return true;
    }
    for (size_t in : stage.input_stages) {
        if (plan.stages[in]->pipeline.output_split.partitions > 1) {
            return true; // keyed input -> one instance per partition
        }
    }
    return false;
}

JoinStrategy JoinStrategyFor(exec::JoinKind kind) {
    switch (kind) {
    case exec::JoinKind::INNER:
        return JoinStrategy::Inner;
    case exec::JoinKind::LEFT:
    case exec::JoinKind::SEMI:
    case exec::JoinKind::ANTI:
    case exec::JoinKind::SINGLE:
    case exec::JoinKind::MARK:
        return JoinStrategy::Left;
    case exec::JoinKind::RIGHT:
    case exec::JoinKind::RIGHT_SEMI:
    case exec::JoinKind::RIGHT_ANTI:
        return JoinStrategy::Right;
    case exec::JoinKind::OUTER:
        return JoinStrategy::Full;
    }
    return JoinStrategy::Inner;
}

DataItemVec Singleton(const std::string &ident, const DataBuffer &buf) {
    return {DataItem{0, ident, BinaryData(buf.data(), buf.data() + buf.size())}};
}

class CompositionWriter {
public:
    // `remaining`: ends with a planner call planning it (nullptr: none).
    CompositionWriter(std::string name, const PhysicalPlan &plan, const PlannerConfig &config, ClientInputs *client,
                      std::vector<std::string> held_sets, const plan::LogicalPlan *remaining)
        : plan_(plan), config_(config), client_(client), held_sets_(std::move(held_sets)), remaining_(remaining),
          dsl_(std::move(name)) {}

    Result<DandelionComposition> Write() {
        if (remaining_) {
            AddInputSet(kSettingsVar, Singleton("cfg", SerializeToBuffer(config_)));
            AddInputSet(kPlanVar, Singleton("plan", SerializeToBuffer(*remaining_)));
        }

        for (const auto &stage : plan_.stages) {
            if (IsDynFilterCombined(*stage)) {
                WriteDynFilterCombine(*stage);
            }
            if (stage->IsMaterialized()) {
                continue; // read by its consumers under its set name
            }
            AddInputSet(StageTemplVar(stage->idx), {DataItem{0, "", SerializePipeline(stage->pipeline)}});
            if (stage->IsLeaf()) {
                const auto &leaf = static_cast<const LeafStage &>(*stage);
                switch (leaf.scan->source->type) {
                case SourceType::LOCAL_TABLE:
                    TRYV(WriteTableLeaf(leaf));
                    break;
                case SourceType::REMOTE_PARQUET:
                    TRYV(WriteParquetLeaf(leaf));
                    break;
                case SourceType::REMOTE_CSV:
                    TRYV(WriteCsvLeaf(leaf));
                    break;
                }
            } else if (stage->input_stages.empty()) {
                return Error("Non leaf stage has no input stages.", ErrorKind::RuntimeError);
            } else {
                WriteStage(*stage);
            }
        }

        // sets from the client that need to be passed to the remaining plan
        if (remaining_ && client_) {
            TRYV(AddPreparedSets(*remaining_));
        }

        // add planning function that writes the remaining plan adaptively
        if (remaining_) {
            WritePlanner(*remaining_);
        }

        for (const auto &set : held_sets_) {
            dsl_.AddInput(set);
        }
        dsl_.AddOutput(kResultSet);
        comp_.name = dsl_.Name();
        comp_.dsl = dsl_.ToDSL();
        return std::move(comp_);
    }

private:
    bool IsDynFilterCombined(const Stage &stage) const {
        return stage.ProducesDynFilter() && MayExecuteParallel(plan_, stage, config_);
    }

    // The sets holding the filters `stages` produce, combined where they were.
    std::vector<std::string> DynFilterVars(const std::vector<uint32_t> &stages) const {
        std::vector<std::string> vars;
        for (uint32_t s : stages) {
            vars.push_back(IsDynFilterCombined(*plan_.stages[s]) ? CombinedDynFilterVar(s) : DynFilterVar(s));
        }
        return vars;
    }

    // How a stage reads the output of the stage `input`.
    Sharding InputSharding(size_t input) const {
        return plan_.stages[input]->pipeline.output_split.partitions > 1 ? Sharding::Keyed : Sharding::All;
    }

    void AddInputSet(const std::string &name, DataItemVec set) {
        dsl_.AddInput(name);
        comp_.in_sets.push_back(std::move(set));
    }

    // Binds the outputs of the stage function `call` running `stage`.
    void AddStageOutputs(FunctionCall &call, const Stage &stage) const {
        const std::string out_var = stage.idx == plan_.root_idx && !remaining_ ? 
                                    kResultSet : plan_.OutputName(stage.idx);
        call.AddOutput("outData", out_var);
        if (stage.ProducesDynFilter()) {
            call.AddOutput("dynFilter", DynFilterVar(stage.idx));
        }
    }

    // The sets the scans of later rounds read.
    Result<void> AddPreparedSets(const plan::LogicalPlan &remaining) {
        for (plan::NodeId n : remaining.TopologicalOrder()) {
            if (remaining[n].kind != plan::NodeKind::SCAN) {
                continue;
            }
            const plan::ScanSource &scan = remaining[n].AsScan();
            switch (scan.source->type) {
            case SourceType::LOCAL_TABLE: {
                TRY(auto blocks, client_->TableBlocks(scan));
                AddInputSet(TableVar(scan.id), std::move(blocks));
                break;
            }
            case SourceType::REMOTE_PARQUET: {
                TRY(auto footers, client_->Footers(scan, /*page_index=*/false));
                AddInputSet(FooterVar(scan.id), std::move(footers.footers));
                AddInputSet(UrlVar(scan.id), std::move(footers.urls));
                break;
            }
            case SourceType::REMOTE_CSV:
                break;
            }
        }
        return Ok();
    }

    Result<void> WriteTableLeaf(const LeafStage &leaf) {
        const std::string data_var = TableVar(leaf.scan->id);
        if (client_) {
            TRY(auto blocks, client_->TableBlocks(*leaf.scan));
            AddInputSet(data_var, std::move(blocks));
        }
        FunctionCall call(Function::PlumeStage);
        call.AddInput("template", Sharding::All, {StageTemplVar(leaf.idx)});
        call.AddInput("inData", Sharding::Keyed, {data_var}, leaf.RunsOnEmptyInput(0));
        AddStageOutputs(call, leaf);
        dsl_.AddCall(std::move(call));
        return Ok();
    }

    // Pruning dynamic filters go through pq_prepare before the fetch, pq_stage evaluates every
    // filter on the rows. Later rounds always plan the regions in pq_prepare.
    Result<void> WriteParquetLeaf(const LeafStage &leaf) {
        const std::string info_var = RemoteInfoVar(leaf.idx);
        const std::string req_var = RemoteReqVar(leaf.idx);
        if (leaf.PrunesByDynFilter() || !client_) {
            TRYV(WriteParquetPrepare(leaf, info_var, req_var));
        } else {
            TRY(auto regions, client_->Regions(leaf));
            AddInputSet(info_var, std::move(regions.region_info));
            AddInputSet(req_var, std::move(regions.chunk_reqs));
        }
        WriteFetch(req_var, RemoteDataVar(leaf.idx));

        FunctionCall call(Function::PlumePqStage);
        call.AddInput("template", Sharding::All, {StageTemplVar(leaf.idx)});
        call.AddInput("regionInfo", Sharding::Keyed, {info_var});
        call.AddInput("inBuffers", Sharding::Keyed, {RemoteDataVar(leaf.idx)});
        if (leaf.ConsumesDynFilter()) {
            call.AddInput("dynFilter", Sharding::All, DynFilterVars(leaf.DynFilterSourceStages()));
        }
        AddStageOutputs(call, leaf);
        call.SetJoinOrder("regionInfo", {{JoinStrategy::Inner, "inBuffers"}});
        dsl_.AddCall(std::move(call));
        return Ok();
    }

    Result<void> WriteParquetPrepare(const LeafStage &leaf, const std::string &info_var, const std::string &req_var) {
        std::vector<exec::DynamicFilterProbeSpec> prune_filters;
        for (const auto &in : leaf.dynamic_filter_inputs) {
            if (in.prune) {
                prune_filters.push_back({in.filter_id, in.file_column});
            }
        }
        const bool has_prune_filters = !prune_filters.empty();
        const auto projection = leaf.scan->projection ? *leaf.scan->projection : std::vector<uint32_t>{};
        auto cfg = ParquetConfigFor(leaf.scan->source->file_row_groups, projection, leaf.scan->pushed_filter.get(),
                                    std::move(prune_filters), leaf.source_splits, config_.coalesce_distance,
                                    config_.max_region_bytes);
        const std::string cfg_var = "cfg_" + std::to_string(leaf.idx);
        const std::string footer_var = FooterVar(leaf.scan->id);
        const std::string url_var = UrlVar(leaf.scan->id);
        ParquetFooters footers;
        if (client_) {
            TRY(footers, client_->Footers(*leaf.scan, /*page_index=*/true));
            cfg.page_index_offsets = std::move(footers.page_index_offsets);
            cfg.page_index_sizes = std::move(footers.page_index_sizes);
        }
        AddInputSet(cfg_var, Singleton("config", SerializeToBuffer(cfg)));
        if (client_) {
            AddInputSet(footer_var, std::move(footers.footers));
            AddInputSet(url_var, std::move(footers.urls));
        }

        FunctionCall call(Function::PlumePqPrepare);
        call.AddInput("config", Sharding::All, {cfg_var});
        call.AddInput("footer", Sharding::AnyKeyed, {footer_var});
        call.AddInput("url", Sharding::AnyKeyed, {url_var});
        if (has_prune_filters) {
            call.AddInput("dynFilter", Sharding::All, DynFilterVars(leaf.DynFilterSourceStages(/*prune_only=*/true)));
        }
        call.AddOutput("region", info_var);
        call.AddOutput("chunkReq", req_var);
        call.SetJoinOrder("footer", {{JoinStrategy::Inner, "url"}});
        dsl_.AddCall(std::move(call));
        return Ok();
    }

    Result<void> WriteCsvLeaf(const LeafStage &leaf) {
        const std::string info_var = RemoteInfoVar(leaf.idx);
        const std::string req_var = RemoteReqVar(leaf.idx);
        const auto projection = leaf.scan->projection ? *leaf.scan->projection : std::vector<uint32_t>{};
        TRY(auto inputs, BuildCSVStageInputs(*leaf.scan->source, projection, leaf.source_splits, config_.max_region_bytes));
        AddInputSet(info_var, std::move(inputs.chunk_info));
        AddInputSet(req_var, std::move(inputs.chunk_reqs));
        WriteFetch(req_var, RemoteDataVar(leaf.idx));

        FunctionCall call(Function::PlumeCsvStage);
        call.AddInput("template", Sharding::All, {StageTemplVar(leaf.idx)});
        call.AddInput("chunkInfo", Sharding::Keyed, {info_var});
        call.AddInput("inBuffers", Sharding::Keyed, {RemoteDataVar(leaf.idx)});
        AddStageOutputs(call, leaf);
        call.SetJoinOrder("chunkInfo", {{JoinStrategy::Inner, "inBuffers"}});
        dsl_.AddCall(std::move(call));
        return Ok();
    }

    void WriteFetch(const std::string &req_var, const std::string &data_var) {
        FunctionCall call(Function::HTTP);
        call.AddInput("requests", Sharding::Each, {req_var});
        call.AddOutput("bodies", data_var);
        dsl_.AddCall(std::move(call));
    }

    // Merges the filter items of all instances of `producer` into one per filter.
    void WriteDynFilterCombine(const Stage &producer) {
        FunctionCall call(Function::PlumeDfCombine);
        call.AddInput("dynFilter", Sharding::ReduceAll, {DynFilterVar(producer.idx)}, /*optional=*/false,
                      /*reduce_feedback=*/"combDynFilter");
        call.AddOutput("combDynFilter", CombinedDynFilterVar(producer.idx));
        dsl_.AddCall(std::move(call));
    }

    void WriteStage(const Stage &stage) {
        // Dandelion only runs a function once every non-optional input holds an item.
        const size_t in = stage.input_stages[0];
        FunctionCall call(Function::PlumeStage);
        call.AddInput("template", Sharding::All, {StageTemplVar(stage.idx)});
        if (stage.IsUnion()) {
            // Every input is split the same way, so the union runs once per partition key.
            std::vector<std::string> vars;
            for (size_t s : stage.input_stages) {
                vars.push_back(plan_.OutputName(s));
            }
            call.AddInput("inData", InputSharding(in), vars, stage.RunsOnEmptyInput(0));
        } else {
            call.AddInput("inData", InputSharding(in), {plan_.OutputName(in)}, stage.RunsOnEmptyInput(0));
        }
        if (stage.LeadsWithJoin()) {
            const size_t in2 = stage.input_stages[1];
            call.AddInput("inData2", InputSharding(in2), {plan_.OutputName(in2)}, stage.RunsOnEmptyInput(1));
            if (InputSharding(in) == Sharding::Keyed && InputSharding(in2) == Sharding::Keyed) {
                const auto &join = static_cast<const exec::JoinTemplate &>(*stage.pipeline.operators[0]);
                call.SetJoinOrder("inData", {{JoinStrategyFor(join.kind), "inData2"}});
            }
        }
        AddStageOutputs(call, stage);
        dsl_.AddCall(std::move(call));
    }

    void WritePlanner(const plan::LogicalPlan &remaining) {
        FunctionCall call(Function::PlumePlanner);
        call.AddInput("cfg", Sharding::All, {kSettingsVar});
        call.AddInput("plan_in", Sharding::All, {kPlanVar});
        for (const auto &set : HeldSets(remaining)) {
            call.AddMetaInput(set);
        }
        call.AddMetaOutput(kResultSet);
        dsl_.AddCall(std::move(call));
    }
    
private:
    const PhysicalPlan &plan_;
    const PlannerConfig &config_;
    ClientInputs *client_;
    std::vector<std::string> held_sets_;
    const plan::LogicalPlan *remaining_;
    Composition dsl_;
    DandelionComposition comp_;
};

} // namespace

Result<DandelionComposition> WriteComposition(const std::string &name, const PhysicalPlan &plan,
        const PlannerConfig &config, ClientInputs *client, std::vector<std::string> held_sets) {
    return CompositionWriter(name, plan, config, client, std::move(held_sets), nullptr).Write();
}

Result<DandelionComposition> WriteComposition(const PhysicalPlan &plan, const plan::LogicalPlan &remaining,
        const PlannerConfig &config, std::vector<std::string> held_sets, ClientInputs *client) {
    const std::string name =
        plan.aqe_round == 0 ? remaining.name : remaining.name + "_r" + std::to_string(plan.aqe_round);
    return CompositionWriter(name, plan, config, client, std::move(held_sets), &remaining).Write();
}

Result<std::vector<std::string>> ParseCompositionInputNames(const DandelionComposition &comp) {
    const std::string marker = "composition " + comp.name + " (";
    size_t start = comp.dsl.find(marker);
    if (start == std::string::npos) {
        return Error("dsl does not contain a 'composition " + comp.name + " (' header", ErrorKind::InvalidInput);
    }
    start += marker.size();
    size_t end = comp.dsl.find(')', start);
    if (end == std::string::npos) {
        return Error("dsl composition header is missing its closing ')'", ErrorKind::InvalidInput);
    }

    std::vector<std::string> names;
    const std::string params = comp.dsl.substr(start, end - start);
    size_t pos = 0;
    while (pos < params.size()) {
        size_t comma = params.find(',', pos);
        std::string tok = params.substr(pos, comma == std::string::npos ? std::string::npos : comma - pos);
        size_t a = tok.find_first_not_of(" \t");
        if (a != std::string::npos) {
            size_t b = tok.find_last_not_of(" \t");
            names.push_back(tok.substr(a, b - a + 1));
        }
        if (comma == std::string::npos) {
            break;
        }
        pos = comma + 1;
    }
    return names;
}


} // namespace plume::dandelion
