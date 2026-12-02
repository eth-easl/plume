#include "plume/plan/planner_passes.hpp"

#include "plume/execution/operators/aggregate.hpp"
#include "plume/execution/operators/join.hpp"
#include "plume/execution/operators/projection.hpp"
#include "plume/execution/operators/window.hpp"

#include "duckdb/common/types/decimal.hpp"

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

bool CanSplitIntoPhases(const exec::AggregateTemplate &agg) {
    for (const auto &spec : agg.aggregates) {
        const std::string &f = spec.func_name;
        if (spec.distinct || (f != "sum" && f != "sum_no_overflow" && f != "count" && f != "count_star" &&
                              f != "min" && f != "max" && f != "avg")) {
            return false;
        }
    }
    return true;
}

// Result type of DuckDB's sum over an avg argument.
ColumnType AvgSumType(const ColumnType &arg) {
    if (arg.id == TypeId::DOUBLE) {
        return ColumnType{TypeId::DOUBLE};
    }
    if (arg.id == TypeId::DECIMAL) {
        return ColumnType{TypeId::DECIMAL, duckdb::Decimal::MAX_WIDTH_DECIMAL, arg.decimal_scale};
    }
    return ColumnType{TypeId::HUGEINT};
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
            const uint32_t splits = MaterializedPartitions(left, join.left_keys)
                                        .value_or(MaterializedPartitions(right, join.right_keys)
                                                      .value_or(Splits(std::max(Rows(left), Rows(right)))));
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
        if (cfg_.early_aggregation && CanSplitIntoPhases(agg)) {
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
        uint32_t splits = cfg_.max_splits;
        if (has_distinct && graph_[input].estimated_rows) {
            splits = Splits(*graph_[input].estimated_rows * 8);
        } else if (!has_distinct && node.estimated_rows) {
            splits = Splits(*node.estimated_rows);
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
        const Node original = graph_[a];
        const auto &agg = original.Op<exec::AggregateTemplate>();
        const NodeId input = original.inputs[0];
        const size_t num_groups = agg.group_keys.size();

        auto partial = std::make_shared<exec::AggregateTemplate>();
        auto final_agg = std::make_shared<exec::AggregateTemplate>();
        Node partial_node;
        partial_node.kind = NodeKind::AGGREGATE;
        partial_node.inputs = {input};
        Node final_node;
        final_node.kind = NodeKind::AGGREGATE;
        final_node.estimated_rows = original.estimated_rows;

        std::unordered_set<ColumnId> used;
        std::vector<ColumnId> exchange_keys;
        for (size_t i = 0; i < num_groups; i++) {
            const auto &g = agg.group_keys[i];
            const bool passes = g.kind == expr::ExprKind::REFERENCE && used.insert(g.ref_index).second;
            const ColumnId pid = passes ? static_cast<ColumnId>(g.ref_index) : graph_.NewColumn();
            partial->group_keys.push_back(g);
            partial_node.columns.push_back({pid, original.columns[i].info});
            final_agg->group_keys.push_back(expr::ExprNode::Reference(pid, g.return_type));
            final_node.columns.push_back(original.columns[i]);
            exchange_keys.push_back(pid);
        }

        const ColumnType kHugeint{TypeId::HUGEINT};
        const ColumnType kInt64{TypeId::INT64};
        const ColumnType kDouble{TypeId::DOUBLE};
        auto add_partial = [&](exec::AggregateSpec spec) {
            const ColumnId id = graph_.NewColumn();
            partial_node.columns.push_back({id, ComputedColumn(spec.func_name, spec.return_type)});
            partial->aggregates.push_back(std::move(spec));
            return id;
        };
        auto add_combine = [&](const std::string &func, ColumnType type, ColumnId arg, ColumnType arg_type) {
            const ColumnId id = graph_.NewColumn();
            final_node.columns.push_back({id, ComputedColumn(func, type)});
            final_agg->aggregates.push_back({func, type, {expr::ExprNode::Reference(arg, arg_type)}});
            return id;
        };

        std::vector<expr::ExprNode> finals;
        bool needs_projection = false;
        for (const auto &spec : agg.aggregates) {
            const std::string &f = spec.func_name;
            if (f == "sum" || f == "sum_no_overflow" || f == "min" || f == "max") {
                // Self-combining and type-preserving; sum_no_overflow only takes INT32/INT64-backed input.
                const ColumnId p = add_partial({f, spec.return_type, spec.arguments});
                const ColumnId c = add_combine(f == "sum_no_overflow" ? "sum" : f, spec.return_type, p,
                                               spec.return_type);
                finals.push_back(expr::ExprNode::Reference(c, spec.return_type));
            } else if (f == "count" || f == "count_star") {
                // The sum of counts widens to HUGEINT: cast back to the count's type.
                const ColumnId p = add_partial({f, spec.return_type, spec.arguments});
                const ColumnId c = add_combine("sum", kHugeint, p, spec.return_type);
                finals.push_back(expr::ExprNode::Cast(expr::ExprNode::Reference(c, kHugeint), spec.return_type, false));
                needs_projection = true;
            } else {
                // avg = sum / count, summed exactly and only divided as DOUBLE at the end.
                const ColumnType sum_type = AvgSumType(spec.arguments.at(0).return_type);
                const ColumnId ps = add_partial({"sum", sum_type, spec.arguments});
                const ColumnId pc = add_partial({"count", kInt64, spec.arguments});
                const ColumnId cs = add_combine("sum", sum_type, ps, sum_type);
                const ColumnId cc = add_combine("sum", kHugeint, pc, kInt64);
                auto num = sum_type.id == TypeId::DOUBLE
                               ? expr::ExprNode::Reference(cs, kDouble)
                               : expr::ExprNode::Cast(expr::ExprNode::Reference(cs, sum_type), kDouble, false);
                auto den = expr::ExprNode::Cast(expr::ExprNode::Reference(cc, kHugeint), kDouble, false);
                auto quotient = expr::ExprNode::Function("/", kDouble, {std::move(num), std::move(den)});
                finals.push_back(spec.return_type.id == TypeId::DOUBLE
                                     ? std::move(quotient)
                                     : expr::ExprNode::Cast(std::move(quotient), spec.return_type, false));
                needs_projection = true;
            }
        }

        if (!needs_projection) {
            // The combines produce the aggregates directly: give them the original ids.
            for (size_t i = num_groups; i < final_node.columns.size(); i++) {
                final_node.columns[i] = original.columns[i];
            }
        }

        partial_node.data = SharedOpTempl(std::move(partial));
        TRY(const NodeId partial_id, graph_.AddNode(std::move(partial_node)));
        const uint32_t splits = num_groups == 0 ? 1
                                : original.estimated_rows ? Splits(*original.estimated_rows)
                                                          : cfg_.max_splits;
        TRY(const NodeId exchange, AddExchange(partial_id, exchange_keys, splits));
        final_node.inputs = {exchange};
        final_node.data = SharedOpTempl(std::move(final_agg));
        TRY(NodeId last, graph_.AddNode(std::move(final_node)));

        if (needs_projection) {
            auto proj = std::make_shared<exec::ProjectionTemplate>();
            for (size_t i = 0; i < num_groups; i++) {
                proj->projections.push_back(
                    expr::ExprNode::Reference(original.columns[i].id, original.columns[i].info.type));
            }
            for (auto &e : finals) {
                proj->projections.push_back(std::move(e));
            }
            Node finish;
            finish.kind = NodeKind::PROJECTION;
            finish.inputs = {last};
            finish.columns = original.columns;
            finish.estimated_rows = original.estimated_rows;
            finish.data = SharedOpTempl(std::move(proj));
            TRY(last, graph_.AddNode(std::move(finish)));
        }
        graph_.Overwrite(a, last);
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
