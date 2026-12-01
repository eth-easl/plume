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
            return Error("BuildStages: an operator references a column its input lacks.", ErrorKind::InvalidInput);
        }
        return *pos;
    };
}

class StageBuilder {
public:
    StageBuilder(const LogicalPlan &graph, const PlannerConfig &cfg) : graph_(graph), cfg_(cfg) { GroupTaps(); }

    Result<std::unique_ptr<PhysicalPlan>> Build() {
        TRY(plan_->root_idx, Lower(graph_.root));
        plan_->output_schema = graph_[graph_.root].OutputSchema();
        return std::move(plan_);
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
        const auto &filters = graph_.dynamic_filters;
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

    Stage &StageAt(size_t idx) { return *plan_->stages[idx]; }

    size_t NewStage(StageType type, Schema input_schema) {
        const size_t idx = plan_->stages.size();
        auto stage = std::make_unique<Stage>(type, idx);
        stage->pipeline.input_schema = std::move(input_schema);
        plan_->stages.push_back(std::move(stage));
        split_assigned_.push_back(false);
        return idx;
    }

    size_t NewLeafStage(const Node &scan) {
        const size_t idx = plan_->stages.size();
        auto stage = std::make_unique<LeafStage>(idx);
        stage->data_source = scan.scan->source;
        stage->projection = scan.scan->projection;
        stage->pushed_filter = scan.scan->pushed_filter;
        stage->source_splits = SplitCount(cfg_, scan.scan->source->cardinality_total);
        stage->pipeline.input_schema = scan.OutputSchema();
        plan_->stages.push_back(std::move(stage));
        split_assigned_.push_back(false);
        return idx;
    }

    // A stage passing `source`'s output on, split by `exchange`.
    size_t PassThroughStage(size_t source, NodeId exchange, bool copy) {
        const Schema schema = StageAt(source).output_schema;
        const size_t idx = NewStage(StageType::COMMON, schema);
        Stage &stage = StageAt(idx);
        stage.input_stages = {source};
        stage.output_schema = schema;
        stage.pipeline.output_split = SplitOf(exchange);
        if (copy) {
            stage.pipeline.operators.push_back(Identity(schema));
        }
        split_assigned_[idx] = true;
        return idx;
    }

    exec::OutputSplit SplitOf(NodeId exchange) const {
        const Node &x = graph_[exchange];
        if (x.exchange.partitions <= 1) {
            return exec::OutputSplit{};
        }
        exec::OutputSplit split;
        split.partitions = x.exchange.partitions;
        for (ColumnId k : x.exchange.keys) {
            split.key_columns.push_back(*x.PositionOf(k));
        }
        return split;
    }

    // The stage whose output carries the exchange's split.
    Result<size_t> SourceOf(NodeId exchange) {
        if (auto it = source_of_.find(exchange); it != source_of_.end()) {
            return it->second;
        }
        TRY(const size_t producer, Lower(graph_[exchange].inputs[0]));
        const exec::OutputSplit split = SplitOf(exchange);
        size_t source = producer;
        if (!split_assigned_[producer]) {
            StageAt(producer).pipeline.output_split = split;
            split_assigned_[producer] = true;
        } else if (!SameSplit(StageAt(producer).pipeline.output_split, split)) {
            source = PassThroughStage(producer, exchange, /*copy=*/false);
        }
        source_of_.emplace(exchange, source);
        return source;
    }

    Result<std::shared_ptr<exec::OperatorTemplate>> LowerOperator(const Node &node) const {
        const Node &left = graph_[node.inputs[0]];
        if (node.kind != NodeKind::JOIN) {
            return MappedCopy(*node.op, PositionsIn(left));
        }
        const Node &right = graph_[node.inputs[1]];
        const auto left_size = static_cast<uint32_t>(left.columns.size());
        auto combined = [&](uint32_t id) -> Result<uint32_t> {
            if (auto pos = left.PositionOf(id)) {
                return *pos;
            }
            TRY(const uint32_t pos, PositionsIn(right)(id));
            return left_size + pos;
        };
        TRY(auto lowered, MappedCopy(*node.op, PositionsIn(left), PositionsIn(right), combined));
        auto join = std::static_pointer_cast<exec::JoinTemplate>(std::move(lowered));
        join->right_schema = right.OutputSchema();
        return join;
    }

    Result<size_t> Lower(NodeId n) {
        if (auto it = stage_of_.find(n); it != stage_of_.end()) {
            return it->second;
        }
        const Node &node = graph_[n];
        size_t s = 0;
        switch (node.kind) {
        case NodeKind::SCAN:
            s = NewLeafStage(node);
            break;
        case NodeKind::UNION: {
            std::vector<size_t> inputs;
            std::unordered_set<NodeId> seen;
            for (NodeId in : node.inputs) {
                TRY(size_t source, SourceOf(in));
                if (!seen.insert(in).second) {
                    // A set can't be bound twice: a repeated input is copied by a stage of its own.
                    source = PassThroughStage(source, in, /*copy=*/true);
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
            s = NewStage(StageType::JOIN, graph_[node.inputs[0]].OutputSchema());
            StageAt(s).input_stages = {probe, build};
            StageAt(s).pipeline.operators.push_back(std::move(join));
            break;
        }
        case NodeKind::EXCHANGE:
            return Error("BuildStages: an exchange is not a stage.", ErrorKind::InvalidInput);
        default: {
            const NodeId in = node.inputs[0];
            if (graph_[in].kind == NodeKind::EXCHANGE) {
                TRY(const size_t source, SourceOf(in));
                s = NewStage(StageType::COMMON, graph_[in].OutputSchema());
                StageAt(s).input_stages = {source};
            } else {
                if (graph_.Consumers()[in].size() != 1) {
                    return Error("BuildStages: a shared node is read without an exchange.", ErrorKind::InvalidInput);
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
            const uint32_t column = *graph_[node].PositionOf(tap.column);
            StageAt(stage).pipeline.operators.push_back(std::make_shared<exec::DynamicFilterBuildTemplate>(
                column, tap.key_type, tap.max_values, tap.bloom_bits, t));
            StageAt(stage).dynamic_filter_outputs.push_back(t);

            for (size_t i : tap.filters) {
                const DynamicFilter &f = graph_.dynamic_filters[i];
                TRY(const size_t consumer, Lower(f.target));
                const uint32_t scan_column = *graph_[f.target].PositionOf(f.target_column);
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

    const LogicalPlan &graph_;
    const PlannerConfig &cfg_;
    std::unique_ptr<PhysicalPlan> plan_ = std::make_unique<PhysicalPlan>();
    std::vector<Tap> taps_;
    std::unordered_map<NodeId, size_t> stage_of_;
    std::unordered_map<NodeId, size_t> source_of_;
    std::vector<bool> split_assigned_;
};

} // namespace

Result<std::unique_ptr<PhysicalPlan>> BuildStages(const LogicalPlan &graph, const PlannerConfig &cfg) {
    return StageBuilder(graph, cfg).Build();
}

} // namespace plume::plan
