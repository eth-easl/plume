#include "plume/plan/planner_passes.hpp"

#include "operator_refs.hpp"

#include "plume/execution/operators/dynamic_filter.hpp"
#include "plume/execution/operators/join.hpp"
#include "plume/execution/operators/projection.hpp"

#include <algorithm>
#include <unordered_map>
#include <unordered_set>

namespace plume::plan {

namespace {

bool SameSplit(const exec::OutputSplit &a, const exec::OutputSplit &b) {
    if (a.partitions != b.partitions) {
        return false;
    }
    auto ka = a.key_columns;
    auto kb = b.key_columns;
    std::sort(ka.begin(), ka.end());
    std::sort(kb.begin(), kb.end());
    return ka == kb;
}

std::shared_ptr<exec::ProjectionTemplate> Identity(const Schema &schema) {
    auto proj = std::make_shared<exec::ProjectionTemplate>();
    for (uint32_t i = 0; i < schema.columns.size(); i++) {
        proj->projections.push_back(expr::ExprNode::Reference(i, schema.columns[i].type));
    }
    return proj;
}

// Maps an id to its position in `node`.
ReferenceMap PositionsIn(const Node &node) {
    return [&node](uint32_t id) -> Result<uint32_t> {
        auto pos = node.PositionOf(id);
        if (!pos) {
            return Error("ToPhysicalPlan: an operator references a column its input lacks.", ErrorKind::InvalidInput);
        }
        return *pos;
    };
}

// A split of `node`'s output by `keys` (columns of `node`).
exec::OutputSplit SplitOver(const Node &node, const std::vector<ColumnId> &keys, uint32_t partitions) {
    if (partitions <= 1) {
        return exec::OutputSplit{};
    }
    exec::OutputSplit split;
    split.partitions = partitions;
    for (ColumnId k : keys) {
        split.key_columns.push_back(*node.PositionOf(k));
    }
    return split;
}

class PhysicalPlanBuilder {
public:
    PhysicalPlanBuilder(const LogicalPlan &exchanged, uint32_t round, const PlannerConfig &cfg)
        : exchanged_(exchanged), cfg_(cfg) {
        physical_->aqe_round = round;
        GroupTaps();
    }

    Result<std::unique_ptr<PhysicalPlan>> Build(const std::vector<NodeId> &outputs) {
        for (NodeId out : outputs) {
            TRYV(Lower(out));
        }
        // Splits are chosen once every output's subplan is lowered, so we know who reads what.
        for (NodeId node : outputs) {
            if (node == exchanged_.root) {
                physical_->root_idx = stage_of_.at(node);
                if (const auto &split = exchanged_.root_split) {
                    physical_->root_idx = ApplySplit(physical_->root_idx,
                                                     SplitOver(exchanged_[node], split->keys, split->partitions));
                }
                physical_->output_schema = exchanged_[node].OutputSchema();
                physical_->output_stages.push_back(physical_->root_idx);
            } else {
                TRY(const size_t stage, SplitForLaterRounds(node));
                physical_->output_stages.push_back(stage);
            }
        }
        return std::move(physical_);
    }

private:
    // Filters sharing build node, column and parameters share one tap.
    struct Tap {
        NodeId build;
        ColumnId column;
        ColumnType key_type;
        uint32_t max_values;
        uint64_t bloom_bits;
        std::vector<size_t> filters;
    };

    void GroupTaps() {
        const auto &filters = exchanged_.dynamic_filters;
        for (size_t i = 0; i < filters.size(); i++) {
            const auto &f = filters[i];
            auto shared = std::find_if(taps_.begin(), taps_.end(), [&](const Tap &t) {
                return t.build == f.build && t.column == f.build_column && t.key_type == f.key_type &&
                       t.max_values == f.max_values && t.bloom_bits == f.bloom_bits;
            });
            if (shared != taps_.end()) {
                shared->filters.push_back(i);
            } else {
                taps_.push_back({f.build, f.build_column, f.key_type, f.max_values, f.bloom_bits, {i}});
            }
        }
    }

    Stage &StageAt(size_t idx) { return *physical_->stages[idx]; }

    size_t NewStage(StageType type, Schema input_schema) {
        const size_t idx = physical_->stages.size();
        auto stage = std::make_unique<Stage>(type, idx);
        stage->pipeline.input_schema = std::move(input_schema);
        physical_->stages.push_back(std::move(stage));
        split_assigned_.push_back(false);
        return idx;
    }

    size_t NewLeafStage(const Node &scan) {
        const size_t idx = physical_->stages.size();
        auto stage = std::make_unique<LeafStage>(idx);
        const ScanSource &source = scan.AsScan();
        stage->scan = scan.ScanPtr();
        stage->source_splits = SplitCount(cfg_, source.source->cardinality);
        stage->pipeline.input_schema = scan.OutputSchema();
        physical_->stages.push_back(std::move(stage));
        split_assigned_.push_back(false);
        return idx;
    }

    // Stands for the set an earlier round stored; already split as it was written.
    size_t NewMaterializedStage(const Node &node) {
        const size_t idx = physical_->stages.size();
        const MaterializedInput &m = node.AsMaterialized();
        auto stage = std::make_unique<MaterializedStage>(idx, m.set_ident);
        stage->pipeline.input_schema = node.OutputSchema();
        stage->pipeline.output_split = SplitOver(node, m.keys, m.partitions);
        physical_->stages.push_back(std::move(stage));
        split_assigned_.push_back(true);
        return idx;
    }

    // A stage passing `source`'s output on, split by `split`.
    size_t PassThroughStage(size_t source, const exec::OutputSplit &split, bool copy) {
        const Schema schema = StageAt(source).output_schema;
        const size_t idx = NewStage(StageType::COMMON, schema);
        Stage &stage = StageAt(idx);
        stage.input_stages = {source};
        stage.output_schema = schema;
        stage.pipeline.output_split = split;
        if (copy) {
            stage.pipeline.operators.push_back(Identity(schema));
        }
        split_assigned_[idx] = true;
        return idx;
    }

    exec::OutputSplit SplitOf(NodeId exchange) const {
        const Node &x = exchanged_[exchange];
        return SplitOver(x, x.AsExchange().keys, x.AsExchange().partitions);
    }

    // The stage carrying `producer`'s output split by `split`.
    size_t ApplySplit(size_t producer, const exec::OutputSplit &split) {
        if (!split_assigned_[producer]) {
            StageAt(producer).pipeline.output_split = split;
            split_assigned_[producer] = true;
            return producer;
        }
        if (SameSplit(StageAt(producer).pipeline.output_split, split)) {
            return producer;
        }
        return PassThroughStage(producer, split, /*copy=*/false);
    }

    // The stage holding `node`'s output for later rounds, split by an exchange they read it through.
    Result<size_t> SplitForLaterRounds(NodeId node) {
        const size_t producer = stage_of_.at(node);
        const auto read = FindLaterRead(exchanged_, node, [this](NodeId n) { return stage_of_.count(n) == 0; });
        if (!read) {
            return producer;
        }
        if (exchanged_[read->exchange].inputs[0] == node) {
            return SourceOf(read->exchange); // this round's readers may use it too
        }
        return ApplySplit(producer, read->split);
    }

    // The stage whose output carries the exchange's split.
    Result<size_t> SourceOf(NodeId exchange) {
        if (auto it = source_of_.find(exchange); it != source_of_.end()) {
            return it->second;
        }
        TRY(const size_t producer, Lower(exchanged_[exchange].inputs[0]));
        const size_t source = ApplySplit(producer, SplitOf(exchange));
        source_of_.emplace(exchange, source);
        return source;
    }

    Result<std::shared_ptr<exec::OperatorTemplate>> LowerOperator(const Node &node) const {
        const Node &left = exchanged_[node.inputs[0]];
        if (node.kind != NodeKind::JOIN) {
            return MappedCopy(node.Op(), PositionsIn(left));
        }
        const Node &right = exchanged_[node.inputs[1]];
        const auto left_size = static_cast<uint32_t>(left.columns.size());
        auto combined = [&](uint32_t id) -> Result<uint32_t> {
            if (auto pos = left.PositionOf(id)) {
                return *pos;
            }
            TRY(const uint32_t pos, PositionsIn(right)(id));
            return left_size + pos;
        };
        TRY(auto lowered, MappedCopy(node.Op(), PositionsIn(left), PositionsIn(right), combined));
        auto join = std::static_pointer_cast<exec::JoinTemplate>(std::move(lowered));
        join->right_schema = right.OutputSchema();
        return join;
    }

    Result<size_t> Lower(NodeId n) {
        if (auto it = stage_of_.find(n); it != stage_of_.end()) {
            return it->second;
        }
        const Node &node = exchanged_[n];
        size_t s = 0;
        switch (node.kind) {
        case NodeKind::SCAN:
            s = NewLeafStage(node);
            break;
        case NodeKind::MATERIALIZED:
            s = NewMaterializedStage(node);
            break;
        case NodeKind::UNION: {
            std::vector<size_t> inputs;
            std::unordered_set<NodeId> seen;
            for (NodeId in : node.inputs) {
                TRY(size_t source, SourceOf(in));
                if (!seen.insert(in).second) {
                    // A set can't be bound twice: a repeated input is copied by a stage of its own.
                    source = PassThroughStage(source, SplitOf(in), /*copy=*/true);
                }
                inputs.push_back(source);
            }
            const Schema schema = node.OutputSchema();
            s = NewStage(StageType::UNION, schema);
            StageAt(s).input_stages = std::move(inputs);
            StageAt(s).pipeline.operators.push_back(Identity(schema));
            break;
        }
        case NodeKind::JOIN: {
            TRY(const size_t probe, SourceOf(node.inputs[0]));
            TRY(const size_t build, SourceOf(node.inputs[1]));
            TRY(auto join, LowerOperator(node));
            s = NewStage(StageType::JOIN, exchanged_[node.inputs[0]].OutputSchema());
            StageAt(s).input_stages = {probe, build};
            StageAt(s).pipeline.operators.push_back(std::move(join));
            break;
        }
        case NodeKind::EXCHANGE:
            return Error("ToPhysicalPlan: an exchange is not a stage.", ErrorKind::InvalidInput);
        default: {
            const NodeId in = node.inputs[0];
            if (exchanged_[in].kind == NodeKind::EXCHANGE || exchanged_[in].kind == NodeKind::MATERIALIZED) {
                size_t source;
                if (exchanged_[in].kind == NodeKind::EXCHANGE) {
                    TRY(source, SourceOf(in));
                } else {
                    TRY(source, Lower(in));
                }
                s = NewStage(StageType::COMMON, exchanged_[in].OutputSchema());
                StageAt(s).input_stages = {source};
            } else {
                if (exchanged_.Consumers()[in].size() != 1) {
                    return Error("ToPhysicalPlan: a shared node is read without an exchange.", ErrorKind::InvalidInput);
                }
                TRY(s, Lower(in));
            }
            TRY(auto op, LowerOperator(node));
            StageAt(s).pipeline.operators.push_back(std::move(op));
            break;
        }
        }
        StageAt(s).output_schema = node.OutputSchema();
        stage_of_.emplace(n, s);
        TRYV(EmitTaps(s, n));
        return s;
    }

    Result<void> EmitTaps(size_t stage, NodeId node) {
        for (uint32_t t = 0; t < taps_.size(); t++) {
            const Tap &tap = taps_[t];
            if (tap.build != node) {
                continue;
            }
            const uint32_t column = *exchanged_[node].PositionOf(tap.column);
            StageAt(stage).pipeline.operators.push_back(std::make_shared<exec::DynamicFilterBuildTemplate>(
                column, tap.key_type, tap.max_values, tap.bloom_bits, t));
            StageAt(stage).dynamic_filter_outputs.push_back(t);

            for (size_t i : tap.filters) {
                const DynamicFilter &f = exchanged_.dynamic_filters[i];
                TRY(const size_t consumer, Lower(f.target));
                const uint32_t scan_column = *exchanged_[f.target].PositionOf(f.target_column);
                Stage &target = StageAt(consumer);
                target.dynamic_filter_inputs.push_back(DynamicFilterInput{
                    t, static_cast<uint32_t>(stage), scan_column, f.target_file_column, f.prune});
                const exec::DynamicFilterProbeSpec spec{t, scan_column};
                auto &probes = target.pipeline.dynamic_filter_probes;
                if (std::find(probes.begin(), probes.end(), spec) == probes.end()) {
                    probes.push_back(spec);
                }
            }
        }
        return Ok();
    }

    const LogicalPlan &exchanged_;
    const PlannerConfig &cfg_;
    std::unique_ptr<PhysicalPlan> physical_ = std::make_unique<PhysicalPlan>();
    std::vector<Tap> taps_;
    std::unordered_map<NodeId, size_t> stage_of_;
    std::unordered_map<NodeId, size_t> source_of_;
    std::vector<bool> split_assigned_;
};

} // namespace

std::optional<LaterRead> FindLaterRead(const LogicalPlan &exchanged, NodeId node,
        const std::function<bool(NodeId)> &reads_later) {
    const auto &consumers = exchanged.Consumers();
    for (NodeId c : consumers[node]) {
        if (exchanged[c].kind != NodeKind::EXCHANGE) {
            continue;
        }
        if (std::any_of(consumers[c].begin(), consumers[c].end(), reads_later)) {
            const Exchange &exchange = exchanged[c].AsExchange();
            return LaterRead{c, SplitOver(exchanged[c], exchange.keys, exchange.partitions)};
        }
    }
    for (NodeId c : consumers[node]) {
        if (exchanged[c].kind == NodeKind::EXCHANGE || !reads_later(c)) {
            continue;
        }
        for (NodeId x : consumers[c]) {
            if (exchanged[x].kind != NodeKind::EXCHANGE) {
                continue;
            }
            const Exchange &exchange = exchanged[x].AsExchange();
            const bool passed_through = std::all_of(exchange.keys.begin(), exchange.keys.end(),
                                                    [&](ColumnId k) { return exchanged[node].Outputs(k); });
            if (passed_through) {
                return LaterRead{x, SplitOver(exchanged[node], exchange.keys, exchange.partitions)};
            }
        }
    }
    return std::nullopt;
}

Result<std::unique_ptr<PhysicalPlan>> ToPhysicalPlan(const LogicalPlan &exchanged, const std::vector<NodeId> &outputs,
        uint32_t round, const PlannerConfig &cfg) {
    return PhysicalPlanBuilder(exchanged, round, cfg).Build(outputs);
}

} // namespace plume::plan
