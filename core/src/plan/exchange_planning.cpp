#include "plume/plan/planner_passes.hpp"

#include "aggregate_phases.hpp"

#include "plume/execution/operators/aggregate.hpp"
#include "plume/execution/operators/join.hpp"
#include "plume/execution/operators/projection.hpp"
#include "plume/execution/operators/window.hpp"

#include <algorithm>
#include <unordered_map>
#include <unordered_set>

namespace plume::plan {

namespace {

// How a node's rows are spread over partitions.
struct Distribution {
    uint32_t partitions = 1;
    // Rows agreeing on any of these key sets share a partition.
    std::vector<std::vector<ColumnId>> key_sets;

    bool HashedWithin(const std::vector<ColumnId> &columns) const {
        if (partitions <= 1) {
            return false;
        }
        for (const auto &keys : key_sets) {
            bool within = !keys.empty();
            for (ColumnId k : keys) {
                within = within && std::find(columns.begin(), columns.end(), k) != columns.end();
            }
            if (within) {
                return true;
            }
        }
        return false;
    }
};

bool SameKeySet(std::vector<ColumnId> a, std::vector<ColumnId> b) {
    std::sort(a.begin(), a.end());
    std::sort(b.begin(), b.end());
    return a == b;
}

bool ProbeKeysCount(exec::JoinKind kind) {
    using K = exec::JoinKind;
    return kind == K::INNER || kind == K::LEFT || kind == K::SEMI || kind == K::ANTI || kind == K::MARK ||
           kind == K::SINGLE;
}

bool BuildKeysCount(exec::JoinKind kind) {
    using K = exec::JoinKind;
    return kind == K::INNER || kind == K::RIGHT || kind == K::RIGHT_SEMI || kind == K::RIGHT_ANTI;
}

Column ComputedColumn(std::string name, ColumnType type) {
    return Column{std::move(name), type, /*nullable=*/true};
}

class ExchangePlanner {
public:
    ExchangePlanner(LogicalPlan &graph, const std::vector<NodeId> &outputs, const PlannerConfig &cfg)
        : graph_(graph), outputs_(outputs.begin(), outputs.end()), cfg_(cfg) {}

    Result<void> Run() {
        const std::vector<NodeId> order = graph_.TopologicalOrder();
        for (NodeId n : order) {
            TRYV(PlanFixedExchanges(n));
        }
        // Aggregates come second: they may reuse an exchange a later consumer of their input makes.
        for (NodeId n : order) {
            if (graph_[n].kind == NodeKind::AGGREGATE) {
                TRYV(PlanAggregate(n));
            }
        }
        return GatherSharedNodes();
    }

private:
    uint32_t Splits(uint64_t rows) const { return SplitCount(cfg_, rows); }
    uint64_t Rows(NodeId n) const { return graph_[n].estimated_rows.value_or(0); }

    // The partitions of the materialized set `input` passes on unchanged, if the set is
    // hash-partitioned by exactly `keys` (in order: the hash depends on it).
    std::optional<uint32_t> MaterializedPartitions(NodeId input, std::vector<ColumnId> keys) const {
        NodeId n = input;
        while (graph_.IsRename(n)) {
            const NodeId in = graph_[n].inputs[0];
            for (auto &k : keys) {
                const auto pos = graph_[n].PositionOf(k);
                if (!pos) {
                    return std::nullopt;
                }
                k = graph_[in].columns[*pos].id;
            }
            n = in;
        }
        const Node &node = graph_[n];
        if (node.kind != NodeKind::MATERIALIZED || node.AsMaterialized().partitions <= 1 ||
            node.AsMaterialized().keys != keys) {
            return std::nullopt;
        }
        return node.AsMaterialized().partitions;
    }

    // An exchange of `input`'s rows. Renames nothing else reads are folded into it, equal
    // exchanges are shared.
    Result<NodeId> AddExchange(NodeId input, std::vector<ColumnId> keys, uint32_t partitions) {
        if (partitions <= 1) {
            partitions = 1;
            keys.clear();
        }
        const std::vector<OutputColumn> columns = graph_[input].columns;
        NodeId source = input;
        while (graph_.IsRename(source) && graph_.Consumers()[source].size() <= 1 && !outputs_.count(source)) {
            RetargetDynamicFilters(source);
            source = graph_[source].inputs[0];
        }
        for (NodeId e : exchanges_[source]) {
            const Node &x = graph_[e];
            if (x.AsExchange().partitions == partitions && SameKeySet(x.AsExchange().keys, keys) &&
                x.ColumnIds() == graph_[input].ColumnIds()) {
                return e;
            }
        }
        Node node;
        node.kind = NodeKind::EXCHANGE;
        node.inputs = {source};
        node.columns = columns;
        node.estimated_rows = graph_[input].estimated_rows;
        node.data = Exchange{std::move(keys), partitions};
        TRY(const NodeId e, graph_.AddNode(std::move(node)));
        exchanges_[source].push_back(e);
        return e;
    }

    // Moves the dynamic filters built at a rename to the node it renames.
    void RetargetDynamicFilters(NodeId rename) {
        const Node &r = graph_[rename];
        for (auto &f : graph_.dynamic_filters) {
            if (f.build == rename) {
                const uint32_t pos = *r.PositionOf(f.build_column);
                f.build = r.inputs[0];
                f.build_column = graph_[f.build].columns[pos].id;
            }
        }
    }

    // A projection of `input` plus a constant broadcast key column.
    Result<std::pair<NodeId, ColumnId>> AppendConstantKey(NodeId input) {
        const ColumnType type{TypeId::INT32};
        auto proj = std::make_shared<exec::ProjectionTemplate>();
        Node node;
        node.kind = NodeKind::PROJECTION;
        node.inputs = {input};
        node.estimated_rows = graph_[input].estimated_rows;
        for (const auto &c : graph_[input].columns) {
            proj->projections.push_back(expr::ExprNode::Reference(c.id, c.info.type));
            node.columns.push_back(c);
        }
        const ColumnId key = graph_.NewColumn();
        proj->projections.push_back(expr::ExprNode::Constant(duckdb::Value::INTEGER(0), type));
        node.columns.push_back({key, ComputedColumn("__key" + std::to_string(node.columns.size()), type)});
        node.data = SharedOpTempl(std::move(proj));
        TRY(const NodeId keyed, graph_.AddNode(std::move(node)));
        return std::make_pair(keyed, key);
    }

    // A projection of `input` onto `columns` (all of them passed through by `input`).
    Result<NodeId> Select(NodeId input, const std::vector<OutputColumn> &columns, std::optional<uint64_t> rows) {
        auto proj = std::make_shared<exec::ProjectionTemplate>();
        for (const auto &c : columns) {
            proj->projections.push_back(expr::ExprNode::Reference(c.id, c.info.type));
        }
        Node node;
        node.kind = NodeKind::PROJECTION;
        node.inputs = {input};
        node.columns = columns;
        node.estimated_rows = rows;
        node.data = SharedOpTempl(std::move(proj));
        return graph_.AddNode(std::move(node));
    }

    Result<void> PlanFixedExchanges(NodeId n) {
        const Node &node = graph_[n];
        switch (node.kind) {
        case NodeKind::JOIN:
            return PlanJoin(n);
        case NodeKind::WINDOW:
            return PlanWindow(n);
        case NodeKind::SORT:
        case NodeKind::TOP_N:
        case NodeKind::LIMIT: {
            TRY(auto gather, AddExchange(node.inputs[0], {}, 1));
            graph_.SetInput(n, 0, gather);
            return Ok();
        }
        case NodeKind::UNION: {
            uint64_t rows = 0;
            for (NodeId in : node.inputs) {
                rows += Rows(in);
            }
            const uint32_t splits = Splits(rows);
            const std::vector<NodeId> inputs = node.inputs;
            for (size_t i = 0; i < inputs.size(); i++) {
                TRY(auto split, AddExchange(inputs[i], graph_[inputs[i]].ColumnIds(), splits));
                graph_.SetInput(n, i, split);
            }
            return Ok();
        }
        default:
            return Ok();
        }
    }

    // The split count of a join of `left` and `right`. A stored side split by its join keys is read as
    // it is if the join adopts its count. The larger side's count is adopted: splitting it again costs
    // a pass over most of the join's input. The smaller side's only if the join gets enough tasks from
    // it: a small stored dimension mustn't make the join with a large fact table run in few tasks.
    uint32_t JoinSplits(NodeId left, const std::vector<ColumnId> &left_keys, NodeId right,
            const std::vector<ColumnId> &right_keys) const {
        const uint32_t wanted = Splits(std::max(Rows(left), Rows(right)));
        auto larger = MaterializedPartitions(left, left_keys);
        auto smaller = MaterializedPartitions(right, right_keys);
        if (Rows(right) > Rows(left)) {
            std::swap(larger, smaller);
        }
        if (larger) {
            return *larger;
        }
        return smaller && *smaller >= wanted ? *smaller : wanted;
    }

    Result<void> PlanJoin(NodeId j) {
        const Node &node = graph_[j];
        const auto &join = node.Op<exec::JoinTemplate>();
        const NodeId left = node.inputs[0];
        const NodeId right = node.inputs[1];
        if (join.left_keys.empty()) {
            return PlanKeylessJoin(j);
        }
        NodeId probe;
        NodeId build;
        if (join.kind == exec::JoinKind::MARK) {
            // NULL-aware: every instance must see whether the build side holds a NULL key.
            const uint32_t splits = MaterializedPartitions(left, join.left_keys).value_or(Splits(Rows(left)));
            TRY(probe, AddExchange(left, join.left_keys, splits));
            TRY(build, AddExchange(right, {}, 1));
        } else {
            const uint32_t splits = JoinSplits(left, join.left_keys, right, join.right_keys);
            TRY(probe, AddExchange(left, join.left_keys, splits));
            TRY(build, AddExchange(right, join.right_keys, splits));
        }
        graph_.SetInput(j, 0, probe);
        graph_.SetInput(j, 1, build);
        return Ok();
    }

    // A join without equi keys: an inner one broadcasts the smaller side to the bigger one's
    // partitions, the others run on a constant key.
    Result<void> PlanKeylessJoin(NodeId j) {
        const Node original = graph_[j];
        auto join = std::make_shared<exec::JoinTemplate>(original.Op<exec::JoinTemplate>());
        NodeId left = original.inputs[0];
        NodeId right = original.inputs[1];
        const bool broadcast = join->kind == exec::JoinKind::INNER;
        if (broadcast && Rows(right) > Rows(left)) {
            std::swap(left, right);
        }
        const uint64_t left_rows = Rows(left);
        const uint64_t right_rows = Rows(right);

        TRY(const auto keyed_left_pair, AppendConstantKey(left));
        TRY(const auto keyed_right_pair, AppendConstantKey(right));
        const auto [keyed_left, left_key] = keyed_left_pair;
        const auto [keyed_right, right_key] = keyed_right_pair;
        join->left_keys = {left_key};
        join->right_keys = {right_key};
        join->keys_match_null = {false};
        join->right_schema = graph_[keyed_right].OutputSchema();

        NodeId probe;
        NodeId build;
        if (broadcast) {
            TRY(probe, AddExchange(keyed_left, graph_[left].ColumnIds(), Splits(left_rows)));
            TRY(build, AddExchange(keyed_right, {}, 1));
        } else {
            const uint32_t splits = Splits(std::max(left_rows, right_rows));
            TRY(probe, AddExchange(keyed_left, {left_key}, splits));
            TRY(build, AddExchange(keyed_right, {right_key}, splits));
        }

        Node keyed;
        keyed.kind = NodeKind::JOIN;
        keyed.inputs = {probe, build};
        keyed.estimated_rows = original.estimated_rows;
        if (HasLeftColumns(join->kind)) {
            keyed.columns = graph_[probe].columns;
        }
        if (HasRightColumns(join->kind)) {
            const auto &rc = graph_[build].columns;
            keyed.columns.insert(keyed.columns.end(), rc.begin(), rc.end());
        }
        if (join->kind == exec::JoinKind::MARK) {
            keyed.columns.push_back(original.columns.back());
        }
        // Nullability as the original join produces it.
        for (auto &c : keyed.columns) {
            if (auto pos = original.PositionOf(c.id)) {
                c.info = original.columns[*pos].info;
            }
        }
        keyed.data = SharedOpTempl(std::move(join));
        TRY(const NodeId keyed_join, graph_.AddNode(std::move(keyed)));
        TRY(const NodeId restored, Select(keyed_join, original.columns, original.estimated_rows));
        graph_.Overwrite(j, restored);
        return Ok();
    }

    Result<void> PlanWindow(NodeId w) {
        const Node &node = graph_[w];
        const auto &functions = node.Op<exec::WindowTemplate>().functions;
        // Split by the partition columns if every function partitions by the same plain columns.
        std::vector<ColumnId> keys;
        bool keyed = !functions[0].partitions.empty();
        for (const auto &p : functions[0].partitions) {
            keyed = keyed && p.kind == expr::ExprKind::REFERENCE;
            keys.push_back(static_cast<ColumnId>(p.ref_index));
        }
        for (const auto &f : functions) {
            keyed = keyed && f.partitions.size() == functions[0].partitions.size();
            for (size_t i = 0; keyed && i < f.partitions.size(); i++) {
                keyed = f.partitions[i].Equals(functions[0].partitions[i]);
            }
        }
        const NodeId input = node.inputs[0];
        const uint64_t rows = Rows(input);
        const uint32_t splits = keyed ? (rows ? Splits(rows) : cfg_.max_splits) : 1;
        TRY(auto exchange, AddExchange(input, keyed ? keys : std::vector<ColumnId>{}, splits));
        graph_.SetInput(w, 0, exchange);
        return Ok();
    }

    Result<void> PlanAggregate(NodeId a) {
        const Node &node = graph_[a];
        const auto &agg = node.Op<exec::AggregateTemplate>();
        const NodeId input = node.inputs[0];
        if (agg.phase == exec::AggregatePhase::PARTIAL) {
            return Ok(); // pre-aggregates each partition of its input, in its input's stage
        }

        std::vector<ColumnId> group_columns;
        for (const auto &g : agg.group_keys) {
            if (g.kind == expr::ExprKind::REFERENCE) {
                group_columns.push_back(static_cast<ColumnId>(g.ref_index));
            }
        }
        if (!group_columns.empty()) {
            if (graph_.Consumers()[input].size() == 1 && DistributionOf(input).HashedWithin(group_columns)) {
                return Ok(); // already partitioned by the group keys: aggregate in place
            }
            TRY(auto existing, KeyedExchangeOf(input, group_columns));
            if (existing) {
                graph_.SetInput(a, 0, *existing);
                return Ok();
            }
        }
        if (agg.phase == exec::AggregatePhase::COMPLETE && cfg_.early_aggregation && CanSplitIntoPhases(agg)) {
            return SplitIntoPhases(a);
        }

        const bool plain_keys = !agg.group_keys.empty() && group_columns.size() == agg.group_keys.size();
        if (!plain_keys) {
            TRY(auto gather, AddExchange(input, {}, 1));
            graph_.SetInput(a, 0, gather);
            return Ok();
        }
        const bool has_distinct = std::any_of(agg.aggregates.begin(), agg.aggregates.end(),
                                              [](const exec::AggregateSpec &s) { return s.distinct; });
        std::optional<uint64_t> groups = node.estimated_rows;
        if (agg.phase == exec::AggregatePhase::FINAL && graph_[input].kind == NodeKind::MATERIALIZED &&
            graph_[input].estimated_rows) {
            // The partial results were counted: there are no more groups than partial rows.
            groups = std::min(groups.value_or(UINT64_MAX), *graph_[input].estimated_rows);
        }
        uint32_t splits = cfg_.max_splits;
        if (has_distinct && graph_[input].estimated_rows) {
            splits = Splits(*graph_[input].estimated_rows * 8);
        } else if (!has_distinct && groups) {
            splits = Splits(*groups);
        }
        TRY(auto exchange, AddExchange(input, group_columns, splits));
        graph_.SetInput(a, 0, exchange);
        return Ok();
    }

    // The same split as an exchange another consumer made of `input` (or of what it renames),
    // if that one is hash-partitioned within `columns`.
    Result<std::optional<NodeId>> KeyedExchangeOf(NodeId input, const std::vector<ColumnId> &columns) {
        const auto &input_columns = graph_[input].columns;
        for (NodeId source = input;; source = graph_[source].inputs[0]) {
            for (NodeId e : exchanges_[source]) {
                const Node &x = graph_[e];
                const Exchange &exchange = x.AsExchange();
                if (exchange.partitions <= 1 || exchange.keys.empty()) {
                    continue;
                }
                // Renames keep positions: the exchange's keys as columns of `input`.
                std::vector<ColumnId> keys;
                for (ColumnId k : exchange.keys) {
                    keys.push_back(input_columns[*x.PositionOf(k)].id);
                }
                if (Distribution{exchange.partitions, {keys}}.HashedWithin(columns)) {
                    TRY(auto added, AddExchange(input, std::move(keys), exchange.partitions));
                    return std::optional<NodeId>(added);
                }
            }
            if (!graph_.IsRename(source)) {
                return std::optional<NodeId>();
            }
        }
    }

    // partial aggregate -> exchange by the group keys -> final aggregate (-> finishing projection)
    Result<void> SplitIntoPhases(NodeId a) {
        const Node &original = graph_[a];
        const size_t num_groups = original.Op<exec::AggregateTemplate>().group_keys.size();
        const uint32_t splits = num_groups == 0 ? 1
                                : original.estimated_rows ? Splits(*original.estimated_rows)
                                                          : cfg_.max_splits;
        TRY(const AggregatePhases phases, AddAggregatePhases(graph_, a));
        TRY(const NodeId exchange, AddExchange(phases.partial, phases.keys, splits));
        graph_.SetInput(phases.final, 0, exchange);
        graph_.Overwrite(a, phases.last);
        distributions_.erase(a);
        return Ok();
    }

    // A shared node's direct (non-exchange) consumers read it through a gather.
    Result<void> GatherSharedNodes() {
        const std::vector<NodeId> order = graph_.TopologicalOrder();
        for (NodeId n : order) {
            if (graph_[n].kind == NodeKind::EXCHANGE) {
                continue;
            }
            std::vector<NodeId> consumers = graph_.Consumers()[n];
            if (consumers.size() <= 1) {
                continue;
            }
            std::sort(consumers.begin(), consumers.end());
            consumers.erase(std::unique(consumers.begin(), consumers.end()), consumers.end());
            for (NodeId c : consumers) {
                if (graph_[c].kind == NodeKind::EXCHANGE) {
                    continue;
                }
                const std::vector<NodeId> inputs = graph_[c].inputs;
                for (size_t i = 0; i < inputs.size(); i++) {
                    if (inputs[i] == n) {
                        TRY(auto gather, AddExchange(n, {}, 1));
                        graph_.SetInput(c, i, gather);
                    }
                }
            }
        }
        return Ok();
    }

    Distribution DistributionOf(NodeId n) {
        if (auto it = distributions_.find(n); it != distributions_.end()) {
            return it->second;
        }
        const Node &node = graph_[n];
        Distribution d;
        switch (node.kind) {
        case NodeKind::EXCHANGE:
            if (node.AsExchange().partitions > 1 && !node.AsExchange().keys.empty()) {
                d = {node.AsExchange().partitions, {node.AsExchange().keys}};
            }
            break;
        case NodeKind::MATERIALIZED:
            if (node.AsMaterialized().partitions > 1 && !node.AsMaterialized().keys.empty()) {
                d = {node.AsMaterialized().partitions, {node.AsMaterialized().keys}};
            }
            break;
        case NodeKind::SCAN:
        case NodeKind::UNION:
            break;
        case NodeKind::JOIN: {
            const auto kind = node.Op<exec::JoinTemplate>().kind;
            const Distribution left = DistributionOf(node.inputs[0]);
            const Distribution right = DistributionOf(node.inputs[1]);
            if (left.partitions > 1 && left.partitions == right.partitions) {
                d.partitions = left.partitions;
                if (ProbeKeysCount(kind)) {
                    d.key_sets = left.key_sets;
                }
                if (BuildKeysCount(kind)) {
                    d.key_sets.insert(d.key_sets.end(), right.key_sets.begin(), right.key_sets.end());
                }
            }
            d = Restrict(d, n, {});
            break;
        }
        case NodeKind::PROJECTION:
        case NodeKind::AGGREGATE: {
            const auto &exprs = node.kind == NodeKind::PROJECTION ? node.Op<exec::ProjectionTemplate>().projections
                                                                  : node.Op<exec::AggregateTemplate>().group_keys;
            std::unordered_map<ColumnId, ColumnId> renamed;
            for (size_t i = 0; i < exprs.size(); i++) {
                if (exprs[i].kind == expr::ExprKind::REFERENCE) {
                    renamed.try_emplace(static_cast<ColumnId>(exprs[i].ref_index), node.columns[i].id);
                }
            }
            d = Restrict(InputDistribution(n), n, renamed);
            break;
        }
        default:
            d = Restrict(InputDistribution(n), n, {});
            break;
        }
        distributions_.emplace(n, d);
        return d;
    }

    // The distribution a single-input node sees: a shared input is read through a gather.
    Distribution InputDistribution(NodeId n) {
        const NodeId input = graph_[n].inputs[0];
        if (graph_[input].kind != NodeKind::EXCHANGE && graph_.Consumers()[input].size() > 1) {
            return Distribution{};
        }
        return DistributionOf(input);
    }

    // `d` as seen at `n`'s output: keys renamed, key sets `n` drops removed.
    Distribution Restrict(const Distribution &d, NodeId n, const std::unordered_map<ColumnId, ColumnId> &renamed) {
        Distribution out;
        out.partitions = d.partitions;
        for (const auto &keys : d.key_sets) {
            std::vector<ColumnId> mapped;
            for (ColumnId k : keys) {
                if (auto it = renamed.find(k); it != renamed.end()) {
                    mapped.push_back(it->second);
                } else if (renamed.empty() && graph_[n].Outputs(k)) {
                    mapped.push_back(k);
                }
            }
            if (mapped.size() == keys.size()) {
                out.key_sets.push_back(std::move(mapped));
            }
        }
        if (out.key_sets.empty()) {
            out.partitions = 1;
        }
        return out;
    }

    LogicalPlan &graph_;
    // Round outputs: kept as nodes of their own, so renames among them aren't folded.
    std::unordered_set<NodeId> outputs_;
    const PlannerConfig &cfg_;
    std::unordered_map<NodeId, std::vector<NodeId>> exchanges_;
    std::unordered_map<NodeId, Distribution> distributions_;
};

} // namespace

Result<LogicalPlan> PlanExchanges(const LogicalPlan &plan, const std::vector<NodeId> &outputs,
        const PlannerConfig &cfg) {
    LogicalPlan graph = plan;
    TRYV(ExchangePlanner(graph, outputs, cfg).Run());
    return graph;
}

} // namespace plume::plan
