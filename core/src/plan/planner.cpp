#include "plume/plan/planner.hpp"

#include "plume/plan/adaptive/adaptive_policy.hpp"
#include "plume/plan/dynamic_filter_candidates.hpp"
#include "plume/plan/planner_passes.hpp"

#include "aggregate_phases.hpp"

#include <algorithm>
#include <unordered_set>

namespace plume::plan {

namespace {

// Determines for each node in the plan whether it is in `nodes` or an unmaterialized input of one.
std::vector<bool> CloseUnderInputs(const LogicalPlan &plan, const std::vector<NodeId> &nodes) {
    std::vector<bool> frontier(plan.size(), false);
    std::vector<NodeId> stack(nodes.begin(), nodes.end());
    while (!stack.empty()) {
        const NodeId n = stack.back();
        stack.pop_back();
        if (frontier[n] || plan[n].kind == NodeKind::MATERIALIZED) {
            continue;
        }
        frontier[n] = true;
        stack.insert(stack.end(), plan[n].inputs.begin(), plan[n].inputs.end());
    }
    return frontier;
}

// Takes renames only a later round reads out of `frontier`, so the round doesn't end at them: the
// round stores the renamed node instead, and the later round reads it through the rename, which
// folds into the reader's exchange. A stored rename only copies rows, and since it can't be folded,
// a shared node's renames each read it through a gather: serially. Only renames with a single
// consumer are taken out, as only those fold: a shared rename would become a stage of its own in
// the later round, a pass over the stored set, while in this round it fuses into its input's stage.
// Renames of a stored set and the root are kept, so every round still makes progress.
void TrimTrailingRenames(const LogicalPlan &plan, std::vector<bool> &frontier) {
    const std::vector<NodeId> &order = plan.TopologicalOrder();
    // Consumers first: a trimmed rename leaves a rename it reads read later too.
    for (auto it = order.rbegin(); it != order.rend(); ++it) {
        const NodeId n = *it;
        if (!frontier[n] || n == plan.root || !plan.IsRename(n) || !frontier[plan[n].inputs[0]]) {
            continue;
        }
        const auto &consumers = plan.Consumers()[n];
        if (consumers.size() == 1 && !frontier[consumers[0]]) {
            frontier[n] = false;
        }
    }
}

// Whether the stage computing `n` reads a node other nodes read too: through a gather,
// serially (shared nodes' direct readers do).
bool ReadsSharedNode(const LogicalPlan &plan, NodeId n) {
    while (true) {
        if (plan.Consumers()[n].size() > 1) {
            return true;
        }
        const NodeKind kind = plan[n].kind;
        if (kind != NodeKind::FILTER && kind != NodeKind::PROJECTION && kind != NodeKind::EXPAND) {
            return false; // a scan, a stored set or a stage of its own
        }
        n = plan[n].inputs[0];
    }
}

// Determines the frontier nodes that have outputs consumed by nodes that are not yet lowered.
std::vector<NodeId> FrontierOutputs(const LogicalPlan &plan, const std::vector<bool> &frontier) {
    std::vector<NodeId> outputs;
    for (NodeId n : plan.TopologicalOrder()) {
        if (!frontier[n]) {
            continue;
        }
        const auto &consumers = plan.Consumers()[n];
        const bool read_later =
            std::any_of(consumers.begin(), consumers.end(), [&](NodeId c) { return !frontier[c]; });
        if (n == plan.root || read_later) {
            outputs.push_back(n);
        }
    }
    return outputs;
}

// Whether `n` reads its inputs in `exchanged` without an exchange in between, so it runs in their
// stages. Nodes exchange planning added (ids from `original_size` on, e.g. aggregate phases) are
// looked through; an aggregate it split into phases kept its id and reads through the exchange.
bool ReadsInPlace(const LogicalPlan &exchanged, NodeId n, size_t original_size) {
    std::vector<NodeId> stack(exchanged[n].inputs.begin(), exchanged[n].inputs.end());
    while (!stack.empty()) {
        const NodeId in = stack.back();
        stack.pop_back();
        if (exchanged[in].kind == NodeKind::EXCHANGE) {
            return false;
        }
        if (in >= original_size) {
            stack.insert(stack.end(), exchanged[in].inputs.begin(), exchanged[in].inputs.end());
        }
    }
    return true;
}

// Adds every node reading the outputs of `frontier` without an exchange (an aggregate already
// partitioned by its group keys, the streaming nodes after it) to `frontier` and `proposal`, so a
// round ends only at an exchange. Ending it before such a node loses its input's partitioning: an
// unsplit stage writes its partitions as one set, which the next round reads in one task. Its
// parallelism is fixed by its input's anyway, so a later round couldn't plan it differently.
// Only a node reading something this round computes is added: one reading only stored sets is the
// policy's to choose, and the policy leaves renames of stored sets to their reader's round, where
// they fold into its exchange instead of copying the set.
Result<void> PullInPlaceConsumers(const LogicalPlan &plan, std::vector<bool> &frontier,
        std::vector<NodeId> &proposal, const PlannerConfig &cfg) {
    TRY(const LogicalPlan exchanged, PlanExchanges(plan, FrontierOutputs(plan, frontier), cfg));
    for (NodeId n : plan.TopologicalOrder()) {
        const Node &node = plan[n];
        if (frontier[n] || node.kind == NodeKind::MATERIALIZED || node.inputs.empty()) {
            continue;
        }
        const bool inputs_ready = std::all_of(node.inputs.begin(), node.inputs.end(), [&](NodeId in) {
            return frontier[in] || plan[in].kind == NodeKind::MATERIALIZED;
        });
        const bool reads_round =
            std::any_of(node.inputs.begin(), node.inputs.end(), [&](NodeId in) { return frontier[in]; });
        if (inputs_ready && reads_round && ReadsInPlace(exchanged, n, plan.size())) {
            frontier[n] = true;
            proposal.push_back(n);
        }
    }
    return Ok();
}

// Splits every aggregate a later round computes over the output of a node in `frontier` into
// partial and final phases, and adds the partial one to `proposal`: this round pre-aggregates
// each of its partitions, so the round stores (and the next one reads) the partial results
// instead of the aggregate's whole input. Only aggregates needing an exchange are left by then
// (`PullInPlaceConsumers`). Not done where this round reads the input serially
// (`ReadsSharedNode`): the next round aggregates it in parallel. Returns whether it split any.
Result<bool> PullPartialAggregates(LogicalPlan &plan, const std::vector<bool> &frontier,
        std::vector<NodeId> &proposal) {
    bool split = false;
    const std::vector<NodeId> order = plan.TopologicalOrder();
    for (NodeId a : order) {
        const Node &node = plan[a];
        if (frontier[a] || node.kind != NodeKind::AGGREGATE) {
            continue;
        }
        const auto &agg = node.Op<exec::AggregateTemplate>();
        const NodeId input = node.inputs[0];
        if (agg.phase != exec::AggregatePhase::COMPLETE || !CanSplitIntoPhases(agg) || !frontier[input] ||
            plan[input].kind == NodeKind::MATERIALIZED || ReadsSharedNode(plan, input)) {
            continue;
        }
        TRY(const AggregatePhases phases, AddAggregatePhases(plan, a));
        plan.Overwrite(a, phases.last);
        proposal.push_back(phases.partial);
        split = true;
    }
    return split;
}

// Whether the round computing `node` scans one of `targets` on the way: a dynamic filter prunes it.
bool ReadsPrunedScan(const LogicalPlan &plan, NodeId node, const std::unordered_set<NodeId> &targets) {
    std::vector<NodeId> stack{node};
    std::unordered_set<NodeId> seen;
    while (!stack.empty()) {
        const NodeId n = stack.back();
        stack.pop_back();
        if (!seen.insert(n).second || plan[n].kind == NodeKind::MATERIALIZED) {
            continue;
        }
        if (targets.count(n)) {
            return true;
        }
        stack.insert(stack.end(), plan[n].inputs.begin(), plan[n].inputs.end());
    }
    return false;
}

// Whether measuring what the nodes of `producer` outside `frontier` read can't change how they are
// planned: they run in one task by the estimates.
bool RunsInOneTask(const LogicalPlan &plan, NodeId producer, const std::vector<bool> &frontier,
        const PlannerConfig &cfg) {
    const std::vector<bool> needed = CloseUnderInputs(plan, {producer});
    for (NodeId n = 0; n < plan.size(); n++) {
        if (!needed[n] || frontier[n]) {
            continue;
        }
        for (NodeId in : plan[n].inputs) {
            const auto &rows = plan[in].estimated_rows;
            if (!rows || SplitCount(cfg, *rows) > 1) {
                return false;
            }
        }
    }
    return true;
}

// Adds the producers of dynamic filters the policy left to a later round to `proposal`, if a filter
// (or the filters of the scan it prunes, and so on) ends up at a large scan of this round. The scan
// runs only once, so a producer planned later comes too late: q6's subquery picks a month of
// `date_dim`, whose filter then keeps a month of `store_sales` instead of five years. Only cheap
// producers are added, as a scan waits for its filters, and only for scans large enough to get every
// split: a smaller one is read faster than its filter is computed. Returns whether it added any.
bool PullFilterProducers(const LogicalPlan &plan, const std::vector<bool> &frontier,
        std::vector<NodeId> &proposal, const PlannerConfig &cfg) {
    const std::vector<NodeId> &order = plan.TopologicalOrder();
    if (std::none_of(order.begin(), order.end(),
                     [&](NodeId n) { return frontier[n] && plan[n].kind == NodeKind::SCAN; })) {
        return false;
    }
    // Every filter a static plan would use.
    const DynamicFilterCandidates candidates = FindDynamicFilterCandidates(plan);
    const std::vector<DynamicFilter> filters =
        DecideDynamicFilters(plan, candidates, std::vector<bool>(plan.size(), true), cfg);

    std::vector<const DynamicFilter *> useful;
    std::vector<bool> seen(filters.size(), false);
    for (size_t i = 0; i < filters.size(); i++) {
        const NodeId target = filters[i].target;
        if (frontier[target] && SplitCount(cfg, plan[target].AsScan().source->cardinality) >= cfg.max_splits) {
            seen[i] = true;
            useful.push_back(&filters[i]);
        }
    }
    bool added = false;
    while (!useful.empty()) {
        const NodeId build = useful.back()->build;
        useful.pop_back();
        // A rename left to a later round isn't missing: the filter is built on what it renames.
        NodeId producer = build;
        while (!frontier[producer] && plan.IsRename(producer)) {
            producer = plan[producer].inputs[0];
        }
        if (!frontier[producer]) {
            if (!RunsInOneTask(plan, producer, frontier, cfg)) {
                continue;
            }
            proposal.push_back(producer);
            added = true;
        }
        // The filters pruning what the producer scans make this one more selective.
        for (size_t i = 0; i < filters.size(); i++) {
            if (!seen[i] && ReadsPrunedScan(plan, build, {filters[i].target})) {
                seen[i] = true;
                useful.push_back(&filters[i]);
            }
        }
    }
    return added;
}

// The set a round output is stored in, split as its stage writes it.
// A set holding rows a dynamic filter pruned assumes no row count: its estimate leaves the pruning to
// the join the filter serves, whose estimate already counts it, so its measured rows correct nothing.
MaterializedInput StoredOutput(const LogicalPlan &plan, NodeId node, const PhysicalPlan &physical, size_t stage,
        bool pruned) {
    const exec::OutputSplit &split = physical.stages[stage]->pipeline.output_split;
    MaterializedInput input;
    input.set_ident = physical.OutputName(stage);
    if (!pruned) {
        input.assumed_rows = plan[node].estimated_rows;
    }
    input.partitions = std::max<uint32_t>(split.partitions, 1);
    if (input.partitions > 1) {
        for (uint32_t k : split.key_columns) {
            input.keys.push_back(plan[node].columns[k].id);
        }
    }
    return input;
}

} // namespace

Result<std::unique_ptr<PhysicalPlan>> PlanNext(LogicalPlan &plan, const PlannerConfig &cfg) {
    if (plan.Done()) {
        return Error("PlanNext: nothing is left to plan.", ErrorKind::InvalidInput);
    }
    if (plan.aqe_round == 0) {
        TRYV(ShareSubplans(plan, cfg));
    }
    // Before anything reads the estimates: the policy, dynamic filters and split counts.
    RescaleEstimates(plan);

    std::vector<NodeId> proposal;
    if (cfg.adaptive && plan.aqe_round + 1 < cfg.max_planning_rounds) {
        TRY(auto policy, MakeAdaptivePolicy(cfg.adaptive_policy));
        proposal = policy->SelectFrontier(plan, cfg);
    }
    const bool partial_round = !proposal.empty();
    if (!partial_round) {
        proposal = EmitAllPolicy().SelectFrontier(plan, cfg);
    }
    std::vector<bool> frontier = CloseUnderInputs(plan, proposal);
    if (partial_round && cfg.dynamic_filter && PullFilterProducers(plan, frontier, proposal, cfg)) {
        frontier = CloseUnderInputs(plan, proposal);
    }
    if (partial_round) {
        TRYV(PullInPlaceConsumers(plan, frontier, proposal, cfg));
    }
    if (cfg.early_aggregation) {
        TRY(const bool split, PullPartialAggregates(plan, frontier, proposal));
        if (split) {
            frontier = CloseUnderInputs(plan, proposal);
        }
    }
    // After the partial aggregates join the round: a rename they read is no longer trailing.
    TrimTrailingRenames(plan, frontier);

    plan.dynamic_filters.clear();
    if (cfg.dynamic_filter) {
        const DynamicFilterCandidates candidates = FindDynamicFilterCandidates(plan);
        plan.dynamic_filters = DecideDynamicFilters(plan, candidates, frontier, cfg);
    }

    const std::vector<NodeId> outputs = FrontierOutputs(plan, frontier);
    TRY(auto exchanged, PlanExchanges(plan, outputs, cfg));
    TRY(auto physical, ToPhysicalPlan(exchanged, outputs, plan.aqe_round, cfg));

    // Filters are decided per round: the nodes they refer to are gone from now on.
    std::unordered_set<NodeId> filter_targets;
    for (const DynamicFilter &f : plan.dynamic_filters) {
        filter_targets.insert(f.target);
    }
    std::vector<bool> pruned(outputs.size());
    for (size_t i = 0; i < outputs.size(); i++) {
        pruned[i] = ReadsPrunedScan(plan, outputs[i], filter_targets);
    }
    plan.dynamic_filters.clear();
    for (size_t i = 0; i < outputs.size(); i++) {
        plan.Materialize(outputs[i],
                         StoredOutput(plan, outputs[i], *physical, physical->output_stages[i], pruned[i]));
    }
    plan.aqe_round++;
    return physical;
}

Result<std::unique_ptr<PhysicalPlan>> PlanStatically(LogicalPlan plan, const PlannerConfig &cfg) {
    PlannerConfig static_cfg = cfg;
    static_cfg.adaptive = false;
    return PlanNext(plan, static_cfg);
}

} // namespace plume::plan
