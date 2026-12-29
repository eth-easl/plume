#include "plume/dandelion/composition.hpp"

#include "plume/common/serial.hpp"
#include "plume/dandelion/dsl.hpp"
#include "plume/execution/operators/join.hpp"
#include "plume/parquet/parquet.hpp"
#include "plume/plan/planner.hpp"

#include <algorithm>
#include <optional>

namespace plume::dandelion {

using plan::LeafStage;
using plan::PhysicalPlan;
using plan::PlannerConfig;
using plan::SourceType;
using plan::StageType;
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

bool MayRunParallel(const PhysicalPlan &plan, const Stage &stage, const PlannerConfig &config) {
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

const char *JoinStrategy(exec::JoinKind kind) {
    switch (kind) {
    case exec::JoinKind::INNER:
        return "inner";
    case exec::JoinKind::LEFT:
    case exec::JoinKind::SEMI:
    case exec::JoinKind::ANTI:
    case exec::JoinKind::SINGLE:
    case exec::JoinKind::MARK:
        return "left";
    case exec::JoinKind::RIGHT:
    case exec::JoinKind::RIGHT_SEMI:
    case exec::JoinKind::RIGHT_ANTI:
        return "right";
    case exec::JoinKind::OUTER:
        return "full";
    }
    return "inner";
}

DataItemVec Singleton(const std::string &ident, const DataBuffer &buf) {
    return {DataItem{0, ident, BinaryData(buf.data(), buf.data() + buf.size())}};
}

class CompositionWriter {
public:
    // `remaining`: ends with a planner call for each of its subtrees (nullptr: none).
    CompositionWriter(std::string name, const PhysicalPlan &plan, const PlannerConfig &config, ClientInputs *client,
                      std::vector<std::string> held_sets, const plan::LogicalPlan *remaining)
        : plan_(plan), config_(config), client_(client), held_sets_(std::move(held_sets)), remaining_(remaining),
          combined_(plan.stages.size(), false) {
        dsl_.name = std::move(name);
    }

    Result<DandelionComposition> Write() {
        if (remaining_) {
            AddInputSet(kSettingsVar, Singleton("cfg", SerializeToBuffer(config_)));
            TRY(subtrees_, plan::CutSubtrees(*remaining_, config_));
            for (size_t i = 0; i < subtrees_.size(); i++) {
                AddInputSet(PlanVar(i), Singleton("plan", SerializeToBuffer(subtrees_[i].plan)));
            }
        }

        for (const auto &stage : plan_.stages) {
            if (stage->ProducesDynFilter() && MayRunParallel(plan_, *stage, config_)) {
                combined_[stage->idx] = true;
                dsl_.calls.push_back(PlumeDfCombine(All(DynFilterVar(stage->idx)), CombinedDynFilterVar(stage->idx)));
            }
        }
        for (const auto &stage : plan_.stages) {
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
                dsl_.calls.push_back(Noted(StageCall(*stage), stage->Summary()));
            }
        }
        if (remaining_ && client_) {
            TRYV(AddPreparedSets(*remaining_));
        }
        for (size_t i = 0; i < subtrees_.size(); i++) {
            const std::string &set = subtrees_[i].result_set;
            dsl_.calls.push_back(PlumePlanner(kSettingsVar, PlanVar(i), HeldSets(subtrees_[i].plan),
                                              set.empty() ? kResultSet : set));
        }
        dsl_.outputs = {kResultSet};
        // A planned composition gets the data inputs of the metafunction application (the held
        // sets) first, then the planner's plan input sets (`in_sets`).
        dsl_.inputs.insert(dsl_.inputs.begin(), held_sets_.begin(), held_sets_.end());
        comp_.name = dsl_.name;
        comp_.dsl = dsl_.ToDSL();
        return std::move(comp_);
    }

private:
    // The set a stage writes: without a planner call, the root writes the composition's output.
    std::string OutVar(size_t stage) const {
        return stage == plan_.root_idx && !remaining_ ? kResultSet : plan_.OutputName(stage);
    }

    // The set holding subtree `i`'s plan.
    std::string PlanVar(size_t i) const {
        return i + 1 == subtrees_.size() ? kPlanVar : std::string(kPlanVar) + "_s" + std::to_string(i);
    }

    void AddInputSet(const std::string &name, DataItemVec set) {
        dsl_.inputs.push_back(name);
        comp_.in_sets.push_back(std::move(set));
    }

    std::string DynFilterOut(const Stage &s) const { return s.ProducesDynFilter() ? DynFilterVar(s.idx) : ""; }

    // The filters `stages` produce, combined where they were.
    Input DynFilters(const std::vector<uint32_t> &stages) const {
        Input in{"all", {}};
        for (uint32_t s : stages) {
            in.sets.push_back(combined_[s] ? CombinedDynFilterVar(s) : DynFilterVar(s));
        }
        return in;
    }

    // Whether `stage` only splits its one input row by row: filters, projections and expands before
    // its output split. Its rows can then be split in any number of invocations, each over some items.
    static bool SplitsRowWise(const Stage &stage) {
        if (stage.type != StageType::COMMON || stage.input_stages.size() != 1 || stage.ProducesDynFilter() ||
            stage.pipeline.output_split.partitions <= 1) {
            return false;
        }
        return std::all_of(stage.pipeline.operators.begin(), stage.pipeline.operators.end(), [](const auto &op) {
            return op->type == exec::OpType::FILTER || op->type == exec::OpType::PROJECTION ||
                   op->type == exec::OpType::EXPAND;
        });
    }

    // How a stage reads the output of `input` as its input `in_idx`.
    Input StageInput(const Stage &stage, size_t in_idx, size_t input) const {
        const bool keyed = plan_.stages[input]->pipeline.output_split.partitions > 1;
        // Dandelion only runs a function once every non-optional input holds an item.
        const bool optional = stage.RunsOnEmptyInput(in_idx);
        // An unsplit set holds an item per task that wrote it: repartitioning it needs no single task
        // reading all of them. Dandelion groups the items into as many invocations as it sees fit, but
        // only those it has: an `anyEach` input doesn't block, so a set this round still writes would
        // be sharded batch by batch as its tasks finish. Only a set an earlier round stored arrives whole.
        const bool stored = plan_.stages[input]->IsMaterialized();
        const char *unkeyed = stored && SplitsRowWise(stage) ? "anyEach" : "all";
        return {keyed ? "keyed" : unkeyed, {plan_.OutputName(input)}, optional};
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
        dsl_.calls.push_back(Noted(PlumeStage(StageTemplVar(leaf.idx), Keyed(data_var, leaf.RunsOnEmptyInput(0)),
                                              std::nullopt, OutVar(leaf.idx), DynFilterOut(leaf)),
                                   leaf.Summary()));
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
        std::optional<Input> dyn_filters;
        if (leaf.ConsumesDynFilter()) {
            dyn_filters = DynFilters(leaf.DynFilterSourceStages());
        }
        dsl_.calls.push_back(Noted(Http(Each(req_var), RemoteDataVar(leaf.idx)), FetchNote(leaf)));
        dsl_.calls.push_back(Noted(PlumePqStage(StageTemplVar(leaf.idx), Keyed(info_var), Keyed(RemoteDataVar(leaf.idx)),
                                                std::move(dyn_filters), OutVar(leaf.idx), DynFilterOut(leaf)),
                                   leaf.Summary()));
        return Ok();
    }

    Result<void> WriteParquetPrepare(const LeafStage &leaf, const std::string &info_var, const std::string &req_var) {
        std::vector<exec::DynamicFilterProbeSpec> prune_filters;
        for (const auto &in : leaf.dynamic_filter_inputs) {
            if (in.prune) {
                prune_filters.push_back({in.filter_id, in.file_column});
            }
        }
        std::optional<Input> dyn_filters;
        if (!prune_filters.empty()) {
            dyn_filters = DynFilters(leaf.DynFilterSourceStages(/*prune_only=*/true));
        }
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
        dsl_.calls.push_back(Noted(PlumePqPrepare(All(cfg_var), AnyKeyed(footer_var), AnyKeyed(url_var),
                                                  std::move(dyn_filters), info_var, req_var),
                                   "stage " + std::to_string(leaf.idx) + " · plan the regions to read of " +
                                       leaf.scan->source->name));
        return Ok();
    }

    Result<void> WriteCsvLeaf(const LeafStage &leaf) {
        const std::string info_var = RemoteInfoVar(leaf.idx);
        const std::string req_var = RemoteReqVar(leaf.idx);
        const auto projection = leaf.scan->projection ? *leaf.scan->projection : std::vector<uint32_t>{};
        TRY(auto inputs, BuildCSVStageInputs(*leaf.scan->source, projection, leaf.source_splits, config_.max_region_bytes));
        AddInputSet(info_var, std::move(inputs.chunk_info));
        AddInputSet(req_var, std::move(inputs.chunk_reqs));
        dsl_.calls.push_back(Noted(Http(Each(req_var), RemoteDataVar(leaf.idx)), FetchNote(leaf)));
        dsl_.calls.push_back(Noted(PlumeCsvStage(StageTemplVar(leaf.idx), Keyed(info_var), Keyed(RemoteDataVar(leaf.idx)),
                                                 OutVar(leaf.idx), DynFilterOut(leaf)),
                                   leaf.Summary()));
        return Ok();
    }

    static FunctionCall Noted(FunctionCall call, std::string note) {
        call.note = std::move(note);
        return call;
    }

    static std::string FetchNote(const LeafStage &leaf) {
        return "stage " + std::to_string(leaf.idx) + " · fetch " + leaf.scan->source->name;
    }

    FunctionCall StageCall(const Stage &stage) const {
        const std::string templ = StageTemplVar(stage.idx);
        if (stage.IsUnion()) {
            // Every input is split the same way, so the union runs once per partition key.
            Input in = StageInput(stage, 0, stage.input_stages[0]);
            in.sets.clear();
            in.grouped = true;
            for (size_t s : stage.input_stages) {
                in.sets.push_back(plan_.OutputName(s));
            }
            return PlumeStage(templ, std::move(in), std::nullopt, OutVar(stage.idx), DynFilterOut(stage));
        }
        Input in = StageInput(stage, 0, stage.input_stages[0]);
        if (!stage.LeadsWithJoin()) {
            return PlumeStage(templ, std::move(in), std::nullopt, OutVar(stage.idx), DynFilterOut(stage));
        }
        Input in2 = StageInput(stage, 1, stage.input_stages[1]);
        std::string join;
        if (in.mode == "keyed" && in2.mode == "keyed") {
            join = JoinStrategy(static_cast<const exec::JoinTemplate &>(*stage.pipeline.operators[0]).kind);
        }
        return PlumeStage(templ, std::move(in), std::move(in2), OutVar(stage.idx), DynFilterOut(stage), join);
    }

    const PhysicalPlan &plan_;
    const PlannerConfig &config_;
    ClientInputs *client_;
    std::vector<std::string> held_sets_;
    const plan::LogicalPlan *remaining_;
    std::vector<plan::Subtree> subtrees_;
    std::vector<bool> combined_;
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
