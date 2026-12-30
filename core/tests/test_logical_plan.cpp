#include "test_util.hpp"

#include "plume/execution/operators/aggregate.hpp"
#include "plume/execution/operators/dynamic_filter.hpp"
#include "plume/execution/operators/filter.hpp"
#include "plume/execution/operators/join.hpp"
#include "plume/execution/operators/limit.hpp"
#include "plume/execution/operators/projection.hpp"
#include "plume/expression/expression.hpp"
#include "plume/dandelion/composition.hpp"
#include "plume/plan/logical_plan.hpp"
#include "plume/plan/planner.hpp"
#include "plume/plan/planner_passes.hpp"
#include "plume/plan/physical_plan.hpp"

#include "plume/common/serial.hpp"

#include "duckdb/common/types/value.hpp"

#include <algorithm>
#include <iterator>

using namespace plume;
using namespace plume::plan;
using namespace plume::exec;
using namespace plume::expr;
using duckdb::ExpressionType;
using duckdb::Value;

namespace {

ColumnType I32() { return {TypeId::INT32}; }
ColumnType I64() { return {TypeId::INT64}; }

Schema TwoColumns() { return Schema{{{"a", I32(), true}, {"b", I32(), true}}}; }

std::shared_ptr<const SourceDescriptor> FakeRemoteSource(std::string name) {
    auto source = std::make_shared<SourceDescriptor>();
    source->type = SourceType::REMOTE_PARQUET;
    source->name = std::move(name);
    source->schema = TwoColumns();
    source->cardinality = 100;
    return source;
}

std::shared_ptr<FilterTemplate> EqFilter(uint32_t column, int32_t k) {
    auto pred = ExprNode::Comparison(ExpressionType::COMPARE_EQUAL, ExprNode::Reference(column, I32()),
                                     ExprNode::Constant(Value::INTEGER(k), I32()));
    return std::make_shared<FilterTemplate>(std::move(pred));
}

// Splits every estimate of 100 rows into 4 partitions.
PlannerConfig SplittingConfig() {
    PlannerConfig cfg;
    cfg.max_splits = 4;
    cfg.target_rows_per_split = 25;
    return cfg;
}

// Builds logical plans from positional operators; the last node built becomes the root.
struct Builder {
    LogicalPlan plan;

    NodeId Scan(std::shared_ptr<const SourceDescriptor> source) {
        auto scan = std::make_shared<ScanSource>();
        scan->source = std::move(source);
        const NodeId n = plan.AddScan(std::move(scan), TwoColumns());
        plan.SetEstimatedRows(n, 100);
        return Root(n);
    }
    NodeId Scan(const std::string &name) { return Scan(FakeRemoteSource(name)); }
    NodeId Filter(NodeId input, uint32_t column, int32_t k) {
        return Root(plan.AddOperator(input, EqFilter(column, k), plan[input].OutputSchema()).unwrap());
    }
    NodeId Join(NodeId left, NodeId right, JoinKind kind = JoinKind::INNER, uint32_t lk = 0, uint32_t rk = 0) {
        auto t = std::make_shared<JoinTemplate>(std::vector<uint32_t>{lk}, std::vector<uint32_t>{rk},
                                                plan[right].OutputSchema(), kind);
        const NodeId n = plan.AddJoin(left, right, std::move(t)).unwrap();
        plan.SetEstimatedRows(n, 100);
        return Root(n);
    }
    NodeId CrossProduct(NodeId left, NodeId right) {
        auto t = std::make_shared<JoinTemplate>(std::vector<uint32_t>{}, std::vector<uint32_t>{},
                                                plan[right].OutputSchema(), JoinKind::INNER);
        return Root(plan.AddJoin(left, right, std::move(t)).unwrap());
    }
    // sum(column `sum_col`) grouped by `group_col`.
    NodeId SumBy(NodeId input, uint32_t group_col, uint32_t sum_col = 1, const std::string &func = "sum") {
        std::vector<AggregateSpec> aggs{{func, I64(), {ExprNode::Reference(sum_col, I32())}}};
        auto t = std::make_shared<AggregateTemplate>(std::move(aggs),
                                                     std::vector<ExprNode>{ExprNode::Reference(group_col, I32())});
        const Schema out = AggregateSchema(*t, plan[input].OutputSchema());
        const NodeId n = plan.AddOperator(input, std::move(t), out).unwrap();
        plan.SetEstimatedRows(n, 100);
        return Root(n);
    }
    NodeId Root(NodeId n) {
        plan.root = n;
        return n;
    }
    ColumnId Id(NodeId node, uint32_t position) const { return plan[node].columns[position].id; }

    std::unique_ptr<PhysicalPlan> Lower(const PlannerConfig &cfg = {}, bool share = true) {
        if (share) {
            ShareSubplans(plan, cfg).unwrap();
        }
        auto exchanged = PlanExchanges(plan, {plan.root}, cfg).unwrap();
        return ToPhysicalPlan(exchanged, {plan.root}, 0, cfg).unwrap();
    }
};

size_t CountOps(const PhysicalPlan &plan, OpType type) {
    size_t n = 0;
    for (auto &s : plan.stages) {
        for (auto &op : s->pipeline.operators) {
            n += op->type == type;
        }
    }
    return n;
}

size_t CountLeaves(const PhysicalPlan &plan) {
    size_t n = 0;
    for (auto &s : plan.stages) {
        n += s->IsLeaf();
    }
    return n;
}

std::vector<const DynamicFilterBuildTemplate *> Taps(const Stage &stage) {
    std::vector<const DynamicFilterBuildTemplate *> out;
    for (auto &op : stage.pipeline.operators) {
        if (auto *d = dynamic_cast<DynamicFilterBuildTemplate *>(op.get())) {
            out.push_back(d);
        }
    }
    return out;
}

const Stage *LeafOf(const PhysicalPlan &plan, const std::string &name) {
    for (auto &s : plan.stages) {
        if (s->IsLeaf() && static_cast<const LeafStage &>(*s).scan->source->name == name) {
            return s.get();
        }
    }
    return nullptr;
}

} // namespace

// --- column ids and lineage ---------------------------------------------------------------

TEST_CASE("logical plan: runtime stats replace the estimate only with a known row count") {
    Builder b;
    const NodeId t = b.Scan("t");
    b.plan.Materialize(t, MaterializedInput{"out_0", {}, 1, std::nullopt});
    CHECK(b.plan[t].estimated_rows == 100u);
    b.plan.SetRuntimeStats("out_0", RuntimeStats{kUndefinedRows, 4096}).unwrap();
    CHECK(b.plan[t].estimated_rows == 100u);
    CHECK(b.plan[t].AsMaterialized().stats->bytes == 4096u);
    b.plan.SetRuntimeStats("out_0", RuntimeStats{7, 4096}).unwrap();
    CHECK(b.plan[t].estimated_rows == 7u);
}

TEST_CASE("logical plan: passthrough columns keep their id, computed columns get a new one") {
    Builder b;
    auto t = b.Scan("t");
    auto f = b.Filter(t, 0, 1);
    CHECK(b.plan[f].ColumnIds() == b.plan[t].ColumnIds());

    auto proj = std::make_shared<ProjectionTemplate>();
    proj->projections.push_back(ExprNode::Reference(1, I32()));
    proj->projections.push_back(ExprNode::Reference(1, I32())); // the same column twice
    proj->projections.push_back(ExprNode::Constant(Value::INTEGER(7), I32()));
    Schema out{{{"b", I32(), true}, {"b2", I32(), true}, {"c", I32(), true}}};
    auto p = b.plan.AddOperator(f, proj, out).unwrap();
    CHECK(b.Id(p, 0) == b.Id(t, 1));
    CHECK(b.Id(p, 1) != b.Id(t, 1)); // a node never outputs an id twice
    CHECK(b.plan[p].Op<ProjectionTemplate>().projections[0].ref_index == b.Id(t, 1));
}

TEST_CASE("logical plan: a self-join renames its build side") {
    Builder b;
    auto t = b.Scan("t");
    auto j = b.Join(t, t);
    const auto &join = b.plan[j];
    CHECK(join.columns.size() == 4);
    CHECK(join.inputs[0] == t);
    CHECK(join.inputs[1] != t);
    CHECK(b.plan.IsRename(join.inputs[1]));
    CHECK(join.Op<JoinTemplate>().right_keys[0] == b.Id(join.inputs[1], 0));
}

TEST_CASE("logical plan: lineage traces through projections and joins and stops at a limit") {
    Builder b;
    auto t = b.Scan("t");
    auto u = b.Scan("u");
    auto j = b.Join(t, u);
    const ColumnId u_b = b.Id(u, 1);
    auto traced = b.plan.TraceToScan(j, u_b);
    CHECK(traced && traced->scan == u && traced->scan_column == 1 && traced->file_column == 1);
    // Cached: the same answer again.
    auto again = b.plan.TraceToScan(j, u_b);
    CHECK(again && again->scan == u);

    auto limit = std::make_shared<LimitTemplate>();
    limit->has_limit = true;
    limit->limit = 1;
    auto l = b.plan.AddOperator(j, limit, b.plan[j].OutputSchema()).unwrap();
    CHECK(!b.plan.TraceToScan(l, u_b));
}

// --- subplan sharing ----------------------------------------------------------------------

TEST_CASE("share subplans: scans of one remote source are read once, differing filters fork") {
    auto src = FakeRemoteSource("t");
    Builder b;
    auto f1 = b.Filter(b.Scan(src), 0, 1);
    auto f2 = b.Filter(b.Scan(src), 0, 2);
    b.Join(f1, f2);
    auto plan = b.Lower();

    CHECK(CountLeaves(*plan) == 1);
    CHECK(LeafOf(*plan, "t")->pipeline.operators.empty()); // no filter fused onto the shared leaf
    CHECK(CountOps(*plan, OpType::FILTER) == 2);
}

TEST_CASE("share subplans: an identical filter over a shared scan is evaluated once") {
    auto src = FakeRemoteSource("t");
    Builder b;
    auto f1 = b.Filter(b.Scan(src), 0, 1);
    auto f2 = b.Filter(b.Scan(src), 0, 1);
    b.Join(f1, f2);
    auto plan = b.Lower();

    CHECK(CountLeaves(*plan) == 1);
    CHECK(CountOps(*plan, OpType::FILTER) == 1);
    // The join reads the filter's stage on both sides.
    for (auto &s : plan->stages) {
        if (s->LeadsWithJoin()) {
            CHECK(s->input_stages[0] == s->input_stages[1]);
        }
    }
}

TEST_CASE("share subplans: disabled, every scan reads its source") {
    auto src = FakeRemoteSource("t");
    Builder b;
    b.Join(b.Scan(src), b.Scan(src));
    PlannerConfig cfg;
    cfg.optimize_remote_fetching = false;
    CHECK(CountLeaves(*b.Lower(cfg)) == 2);
}

// --- exchanges and aggregates -------------------------------------------------------------

TEST_CASE("exchanges: an aggregate over an unpartitioned input runs in two phases") {
    Builder b;
    b.SumBy(b.Scan("t"), 0);
    auto plan = b.Lower(SplittingConfig());
    CHECK(CountOps(*plan, OpType::AGGREGATE) == 2);
    CHECK(plan->stages.size() == 2);
    CHECK(LeafOf(*plan, "t")->pipeline.output_split.partitions == 4);
}

TEST_CASE("exchanges: an aggregate fuses into a join stage partitioned by its group key") {
    for (uint32_t group_col : {0u, 2u}) { // probe key, build key
        Builder b;
        b.SumBy(b.Join(b.Scan("t"), b.Scan("u")), group_col);
        auto plan = b.Lower(SplittingConfig());
        CHECK(CountOps(*plan, OpType::AGGREGATE) == 1);
        CHECK(plan->stages.size() == 3);
        const Stage &root = *plan->stages[plan->root_idx];
        CHECK(root.pipeline.operators.size() == 2);
        CHECK(root.pipeline.operators[0]->type == OpType::JOIN);
        CHECK(root.pipeline.operators[1]->type == OpType::AGGREGATE);
    }
    // A non-key column isn't partitioned.
    Builder b;
    b.SumBy(b.Join(b.Scan("t"), b.Scan("u")), 1, 0);
    CHECK(CountOps(*b.Lower(SplittingConfig()), OpType::AGGREGATE) == 2);
}

TEST_CASE("exchanges: only join sides whose keys can't be NULL-extended partition the output") {
    struct Case {
        JoinKind kind;
        bool probe_ok;
        bool build_ok;
    };
    for (Case c : {Case{JoinKind::LEFT, true, false}, Case{JoinKind::RIGHT, false, true},
                   Case{JoinKind::OUTER, false, false}}) {
        for (bool probe_key : {true, false}) {
            Builder b;
            b.SumBy(b.Join(b.Scan("t"), b.Scan("u"), c.kind), probe_key ? 0 : 2);
            const bool fused = probe_key ? c.probe_ok : c.build_ok;
            CHECK(CountOps(*b.Lower(SplittingConfig()), OpType::AGGREGATE) == (fused ? 1u : 2u));
        }
    }
}

TEST_CASE("exchanges: partitioning passes through filters") {
    Builder b;
    auto j = b.Join(b.Scan("t"), b.Scan("u"));
    b.SumBy(b.Filter(j, 1, 3), 0);
    CHECK(CountOps(*b.Lower(SplittingConfig()), OpType::AGGREGATE) == 1);
}

TEST_CASE("exchanges: a single partition is not a partitioning") {
    Builder b;
    b.SumBy(b.Join(b.Scan("t"), b.Scan("u")), 0);
    CHECK(CountOps(*b.Lower(), OpType::AGGREGATE) == 2);
}

TEST_CASE("exchanges: an aggregate reuses the split a later join makes of its shared input") {
    Builder b;
    auto t = b.Scan("t");
    auto agg = b.SumBy(t, 0);
    auto j = b.Join(t, b.Scan("u")); // splits t by column 0
    b.Join(agg, j);
    auto plan = b.Lower(SplittingConfig());

    CHECK(CountOps(*plan, OpType::AGGREGATE) == 1);
    const Stage &leaf = *LeafOf(*plan, "t");
    CHECK(leaf.pipeline.output_split.partitions == 4);
    CHECK(leaf.pipeline.output_split.key_columns == std::vector<uint32_t>{0});
}

TEST_CASE("exchanges: early aggregation disabled, an unpartitioned aggregate runs once") {
    Builder b;
    b.SumBy(b.Scan("t"), 0);
    PlannerConfig cfg = SplittingConfig();
    cfg.early_aggregation = false;
    auto plan = b.Lower(cfg);
    CHECK(CountOps(*plan, OpType::AGGREGATE) == 1);
    CHECK(LeafOf(*plan, "t")->pipeline.output_split.partitions == 4);
}

TEST_CASE("exchanges: a cross product broadcasts the smaller side and keeps the column order") {
    Builder b;
    auto small = b.Scan("small");
    b.plan.SetEstimatedRows(small, 10);
    auto big = b.Scan("big");
    b.plan.SetEstimatedRows(big, 1000);
    auto cp = b.CrossProduct(small, big);
    const auto ids = b.plan[cp].ColumnIds();

    auto exchanged = PlanExchanges(b.plan, {b.plan.root}, SplittingConfig()).unwrap();
    CHECK(exchanged.root == b.plan.root);
    CHECK(exchanged[exchanged.root].ColumnIds() == ids);
    auto plan = ToPhysicalPlan(exchanged, {b.plan.root}, 0, SplittingConfig()).unwrap();
    const Stage *join = nullptr;
    for (auto &s : plan->stages) {
        if (s->LeadsWithJoin()) {
            join = s.get();
        }
    }
    CHECK(join != nullptr);
    CHECK(plan->stages[join->input_stages[0]]->pipeline.output_split.partitions == 4); // big probes
    CHECK(plan->stages[join->input_stages[1]]->pipeline.output_split.partitions == 1); // small is broadcast
}

// Stores `node`'s output as `rows` rows, split `partitions` ways by its first column.
void Store(Builder &b, NodeId node, uint64_t rows, uint32_t partitions) {
    MaterializedInput m;
    m.set_ident = "set_" + std::to_string(node);
    m.keys = {b.Id(node, 0)};
    m.partitions = partitions;
    m.stats = RuntimeStats{rows, 0};
    b.plan.Materialize(node, std::move(m));
}

// The partitions both inputs of the (only) join are read in.
std::pair<uint32_t, uint32_t> JoinInputSplits(const PhysicalPlan &plan) {
    for (auto &s : plan.stages) {
        if (s->LeadsWithJoin()) {
            return {plan.stages[s->input_stages[0]]->pipeline.output_split.partitions,
                    plan.stages[s->input_stages[1]]->pipeline.output_split.partitions};
        }
    }
    return {0, 0};
}

TEST_CASE("exchanges: a join adopts a stored split only if it gets enough tasks from it") {
    struct Case {
        uint64_t left_rows;
        uint32_t left_split; // 0: not stored
        uint64_t right_rows;
        uint32_t right_split;
        uint32_t expected;
    };
    // 25 rows per split, at most 4 splits.
    for (const Case &c : std::vector<Case>{
             {100, 0, 10, 2, 4},  // a small stored side has too few splits for the join
             {10, 2, 100, 0, 4},  // on either side
             {100, 4, 10, 2, 4},  // both stored: the larger one's
             {100, 2, 10, 4, 2},  // even if it has fewer splits
             {50, 0, 10, 4, 4},   // a small stored side with enough splits is read as it is
             {50, 0, 10, 2, 2},
         }) {
        Builder b;
        const NodeId left = b.Scan("t"), right = b.Scan("u");
        b.Join(left, right);
        b.plan.SetEstimatedRows(left, c.left_rows);
        b.plan.SetEstimatedRows(right, c.right_rows);
        if (c.left_split) {
            Store(b, left, c.left_rows, c.left_split);
        }
        if (c.right_split) {
            Store(b, right, c.right_rows, c.right_split);
        }
        auto plan = b.Lower(SplittingConfig(), /*share=*/false);
        const auto splits = JoinInputSplits(*plan);
        CHECK(splits.first == c.expected);
        CHECK(splits.second == c.expected);
    }
}

TEST_CASE("stages: a node split two different ways feeds each consumer its own split") {
    Builder b;
    auto f = b.Filter(b.Scan("t"), 0, 1);
    auto j0 = b.Join(f, b.Scan("u0"), JoinKind::INNER, 0, 0); // f split by column 0
    auto j1 = b.Join(f, b.Scan("u1"), JoinKind::INNER, 1, 0); // f split by column 1
    b.CrossProduct(j0, j1);
    auto plan = b.Lower(SplittingConfig());

    int checked = 0;
    for (auto &s : plan->stages) {
        if (!s->LeadsWithJoin()) {
            continue;
        }
        const auto &join = static_cast<const JoinTemplate &>(*s->pipeline.operators[0]);
        const auto &probe = plan->stages[s->input_stages[0]]->pipeline.output_split;
        if (probe.partitions == 4 && probe.key_columns.size() == 1) {
            CHECK(probe.key_columns[0] == join.left_keys[0]);
            checked++;
        }
    }
    CHECK(checked >= 2);
    CHECK(CountOps(*plan, OpType::FILTER) == 1);
}

TEST_CASE("stages: a set the same round still writes is never read item by item") {
    // The shared join is read by two filters, each split another way: through a gather of the join's
    // unsplit output, which its tasks are still writing.
    Builder b;
    auto j = b.Join(b.Scan("t"), b.Scan("u"));
    auto j0 = b.Join(b.Filter(j, 1, 1), b.Scan("v0"), JoinKind::INNER, 1, 0);
    auto j1 = b.Join(b.Filter(j, 1, 2), b.Scan("v1"), JoinKind::INNER, 1, 0);
    b.CrossProduct(j0, j1);
    auto plan = b.Lower(SplittingConfig());
    const std::string dsl = dandelion::WriteComposition("q", *plan, SplittingConfig(), nullptr).unwrap().dsl;
    // Read as `anyEach`, Dandelion would shard every batch the join's tasks push on its own.
    CHECK_MSG(dsl.find("FILTER(b = 1) · split 4\n  plume_stage (template = all st_3, inData = all out_2)") !=
                  std::string::npos, dsl);
    CHECK_MSG(dsl.find("anyEach") == std::string::npos, dsl);
}

// --- adaptive rounds ----------------------------------------------------------------------

namespace {

PlannerConfig AdaptiveConfig() {
    PlannerConfig cfg = SplittingConfig();
    cfg.adaptive = true;
    cfg.adaptive_policy = "scans_first";
    cfg.dynamic_filter = false;
    return cfg;
}

// An identity projection: passes every column on with its id, so the plan sees a rename.
NodeId Identity(Builder &b, NodeId input) {
    auto proj = std::make_shared<ProjectionTemplate>();
    const Schema schema = b.plan[input].OutputSchema();
    for (uint32_t i = 0; i < schema.columns.size(); i++) {
        proj->projections.push_back(ExprNode::Reference(i, schema.columns[i].type));
    }
    return b.Root(b.plan.AddOperator(input, std::move(proj), schema).unwrap());
}

} // namespace

TEST_CASE("adaptive: a round stores a shared scan split, not its renames gathered") {
    auto src = FakeRemoteSource("t");
    Builder b;
    auto j0 = b.Join(b.Scan(src), b.Scan("u0"));
    auto j1 = b.Join(b.Scan(src), b.Scan("u1")); // reads the shared scan through a rename
    b.CrossProduct(j0, j1);
    const PlannerConfig cfg = AdaptiveConfig();

    auto r0 = PlanNext(b.plan, cfg).unwrap();
    CHECK(CountLeaves(*r0) == 3);
    for (auto &s : r0->stages) {
        CHECK(s->IsLeaf()); // no gather of the scan, no copy of a rename
    }
    CHECK(LeafOf(*r0, "t")->pipeline.output_split.partitions == 4);

    auto r1 = PlanNext(b.plan, cfg).unwrap();
    int joins = 0;
    for (auto &s : r1->stages) {
        if (!s->LeadsWithJoin() || s->input_stages.size() != 2) {
            continue;
        }
        const Stage &probe = *r1->stages[s->input_stages[0]];
        if (probe.IsMaterialized() && probe.pipeline.output_split.partitions > 1) {
            CHECK(probe.pipeline.output_split.partitions == 4); // read keyed, as stored
            joins++;
        }
    }
    CHECK(joins == 2);
}

TEST_CASE("adaptive: a rename of a stored set is left to the round of its reader") {
    auto src = FakeRemoteSource("t");
    Builder b;
    auto j0 = b.Join(b.Scan(src), b.Scan("u"));
    b.Join(j0, b.Scan(src)); // reads the shared scan through a rename, once j0 is done
    const PlannerConfig cfg = AdaptiveConfig();

    PlanNext(b.plan, cfg).unwrap();
    auto r1 = PlanNext(b.plan, cfg).unwrap();
    for (auto &s : r1->stages) {
        CHECK(s->IsMaterialized() || s->LeadsWithJoin()); // no stage copies the rename
    }
    CHECK(CountOps(*r1, OpType::JOIN) == 1);
}

TEST_CASE("adaptive: renames at the root and over a scan still let every round progress") {
    Builder b;
    auto renamed = Identity(b, b.Scan("t"));
    Identity(b, b.Join(renamed, b.Scan("u")));
    const PlannerConfig cfg = AdaptiveConfig();

    int rounds = 0;
    while (!b.plan.Done() && rounds < 8) {
        PlanNext(b.plan, cfg).unwrap();
        rounds++;
    }
    CHECK(b.plan.Done());
    CHECK(rounds == 2);
}

// Plans every round of `b`'s plan; returns them.
std::vector<std::unique_ptr<PhysicalPlan>> PlanRounds(Builder &b, const PlannerConfig &cfg) {
    std::vector<std::unique_ptr<PhysicalPlan>> rounds;
    while (!b.plan.Done() && rounds.size() < 8) {
        rounds.push_back(PlanNext(b.plan, cfg).unwrap());
    }
    return rounds;
}

// The types of the operators of the stage leading with a join, if there is one.
std::vector<OpType> JoinStageOps(const PhysicalPlan &plan) {
    std::vector<OpType> ops;
    for (auto &s : plan.stages) {
        if (s->LeadsWithJoin()) {
            for (auto &op : s->pipeline.operators) {
                ops.push_back(op->type);
            }
        }
    }
    return ops;
}

TEST_CASE("adaptive: an aggregate grouped by the join key runs in the join's round") {
    for (const std::string func : {"sum", "stddev_samp"}) { // splittable into phases or not
        Builder b;
        b.SumBy(b.Join(b.Scan("t"), b.Scan("u")), 0, 1, func);
        auto rounds = PlanRounds(b, AdaptiveConfig());
        CHECK_MSG(b.plan.Done() && rounds.size() == 2, func);
        CHECK_MSG(JoinStageOps(*rounds[1]) == (std::vector<OpType>{OpType::JOIN, OpType::AGGREGATE}), func);
        CHECK_MSG(CountOps(*rounds[1], OpType::AGGREGATE) == 1, func); // complete: no partial phase
    }
}

TEST_CASE("adaptive: a filter after an in-place aggregate joins the round too") {
    Builder b;
    b.Filter(b.SumBy(b.Join(b.Scan("t"), b.Scan("u")), 0), 0, 7);
    auto rounds = PlanRounds(b, AdaptiveConfig());
    CHECK(rounds.size() == 2);
    CHECK(JoinStageOps(*rounds[1]) == (std::vector<OpType>{OpType::JOIN, OpType::AGGREGATE, OpType::FILTER}));
}

TEST_CASE("adaptive: an aggregate needing a different key still gets a partial phase") {
    Builder b;
    b.SumBy(b.Join(b.Scan("t"), b.Scan("u")), 1, 0); // a non-key column
    auto rounds = PlanRounds(b, AdaptiveConfig());
    CHECK(rounds.size() == 3);
    CHECK(JoinStageOps(*rounds[1]) == (std::vector<OpType>{OpType::JOIN, OpType::AGGREGATE}));
    const Stage &out = *rounds[1]->stages[rounds[1]->output_stages[0]];
    CHECK(out.pipeline.output_split.partitions == 4); // written split for the final phase
    for (auto &s : rounds[2]->stages) {
        if (!s->IsMaterialized()) {
            const Stage &in = *rounds[2]->stages[s->input_stages[0]];
            CHECK(in.IsMaterialized());
            CHECK(in.pipeline.output_split.partitions == 4); // read keyed, as stored
        }
    }
}

TEST_CASE("adaptive: a final aggregate over measured partial rows is split by them") {
    Builder b;
    const NodeId agg = b.SumBy(b.Join(b.Scan("t"), b.Scan("u")), 1, 0); // a non-key column
    b.plan.SetEstimatedRows(agg, 10);                                    // one split, by the estimate
    const PlannerConfig cfg = AdaptiveConfig();

    PlanNext(b.plan, cfg).unwrap();
    auto r1 = PlanNext(b.plan, cfg).unwrap();
    CHECK(JoinStageOps(*r1) == (std::vector<OpType>{OpType::JOIN, OpType::AGGREGATE})); // partial
    const size_t partial = r1->output_stages[0];
    CHECK(r1->stages[partial]->pipeline.output_split.partitions == 1);
    b.plan.SetRuntimeStats(r1->OutputName(partial), RuntimeStats{1000, 0}).unwrap();

    auto r2 = PlanNext(b.plan, cfg).unwrap();
    CHECK(b.plan.Done());
    bool final_split = false;
    for (auto &s : r2->stages) {
        if (s->IsMaterialized() || s->pipeline.operators.empty() ||
            s->pipeline.operators[0]->type != OpType::AGGREGATE) {
            continue;
        }
        final_split = r2->stages[s->input_stages[0]]->pipeline.output_split.partitions == 4;
    }
    CHECK(final_split); // the final phase runs 4-way, not in one task

    // The unsplit partial rows are repartitioned item by item, not by one task reading them all.
    const std::string stored = r1->OutputName(partial);
    const std::string dsl = dandelion::WriteComposition("q", *r2, cfg, nullptr, {stored}).unwrap().dsl;
    CHECK_MSG(dsl.find("inData = anyEach " + stored + ")") != std::string::npos, dsl);
    CHECK_MSG(dsl.find("inData = all " + stored) == std::string::npos, dsl);
}

// As q6: a subquery picks the rows of `dim` that keep a part of `fact`.
TEST_CASE("adaptive: a cheap filter producer runs in the round of the large scan it prunes") {
    struct Case {
        uint64_t fact_rows;     // of the scan at the end of the filter chain
        uint64_t subquery_rows; // the subquery reads
        bool pulled;
    };
    for (const Case &c : {Case{100'000, 20, true},      // one task, prunes a scan that gets every split
                          Case{100'000, 1000, false},   // more than one task: planned from measured rows
                          Case{50, 20, false}}) {       // a scan too small to wait for a filter
        Builder b;
        auto source = [&](const std::string &name, uint64_t rows) {
            auto src = std::make_shared<SourceDescriptor>(*FakeRemoteSource(name));
            src->cardinality = rows;
            const NodeId n = b.Scan(src);
            b.plan.SetEstimatedRows(n, rows);
            return n;
        };
        const NodeId fact = source("fact", c.fact_rows);
        const NodeId dim = source("dim", 30);
        const NodeId subquery = b.SumBy(source("small", c.subquery_rows), 0);
        b.plan.SetEstimatedRows(subquery, 1);
        const NodeId picked = b.Join(dim, subquery, JoinKind::INNER, /*lk=*/1, /*rk=*/0);
        b.plan.SetEstimatedRows(picked, 1);
        b.Join(fact, picked);
        PlannerConfig cfg = AdaptiveConfig();
        cfg.dynamic_filter = true;

        auto r0 = PlanNext(b.plan, cfg).unwrap();
        CHECK(!b.plan.Done());
        CHECK(LeafOf(*r0, "dim")->dynamic_filter_inputs.size() == (c.pulled ? 1 : 0));
        if (c.pulled) {
            CHECK(LeafOf(*r0, "fact")->dynamic_filter_inputs.size() == 1);
        }
        CHECK(CountOps(*r0, OpType::JOIN) == 0); // the rest still waits for the scans' rows
    }
}

// --- subtrees ---------------------------------------------------------------------------------

namespace {

// The sets `plan` reads, sorted.
std::vector<std::string> StoredSets(const LogicalPlan &plan) {
    std::vector<std::string> sets;
    for (NodeId n : plan.TopologicalOrder()) {
        if (plan[n].kind == NodeKind::MATERIALIZED) {
            sets.push_back(plan[n].AsMaterialized().set_ident);
        }
    }
    std::sort(sets.begin(), sets.end());
    return sets;
}

// Plans the scans of `b`'s plan and cuts the rest.
std::vector<Subtree> CutAfterScans(Builder &b, const PlannerConfig &cfg) {
    PlanNext(b.plan, cfg).unwrap();
    return CutSubtrees(b.plan, cfg).unwrap();
}

} // namespace

TEST_CASE("subtrees: joins that don't depend on each other are planned on their own") {
    Builder b;
    auto left = b.Join(b.Scan("t"), b.Scan("u"));
    auto right = b.Join(b.Scan("v"), b.Scan("w"));
    b.Join(left, right);
    b.plan.name = "q";
    PlannerConfig cfg = AdaptiveConfig();
    auto subtrees = CutAfterScans(b, cfg);
    CHECK(subtrees.size() == 3);

    const auto first = StoredSets(subtrees[0].plan), second = StoredSets(subtrees[1].plan);
    CHECK(first.size() == 2);
    CHECK(second.size() == 2);
    std::vector<std::string> both;
    std::set_intersection(first.begin(), first.end(), second.begin(), second.end(), std::back_inserter(both));
    CHECK(both.empty());
    CHECK(subtrees[0].plan.name == "q_r0s0");
    CHECK(subtrees[1].plan.name == "q_r0s1");
    CHECK(subtrees[2].plan.name == "q");
    CHECK(subtrees[2].result_set.empty());
    CHECK((StoredSets(subtrees[2].plan) == std::vector<std::string>{subtrees[0].result_set, subtrees[1].result_set}));

    cfg.adaptive_subtrees = false;
    CHECK(CutSubtrees(b.plan, cfg).unwrap().size() == 1);
}

TEST_CASE("subtrees: a subtree writes the split its reader records") {
    Builder b;
    auto left = b.Join(b.Scan("t"), b.Scan("u"));
    auto right = b.Join(b.Scan("v"), b.Scan("w"));
    b.Join(left, right, JoinKind::INNER, /*lk=*/1, /*rk=*/1);
    const PlannerConfig cfg = AdaptiveConfig();
    auto subtrees = CutAfterScans(b, cfg);
    const LogicalPlan &rest = subtrees.back().plan;
    size_t read = 0;
    for (NodeId n : rest.TopologicalOrder()) {
        if (rest[n].kind != NodeKind::MATERIALIZED) {
            continue;
        }
        const MaterializedInput &m = rest[n].AsMaterialized();
        CHECK(m.partitions == 4);
        CHECK(m.keys == std::vector<ColumnId>{rest[n].columns[1].id});
        CHECK(m.assumed_rows == std::optional<uint64_t>(100));
        for (Subtree &s : subtrees) {
            if (s.result_set != m.set_ident) {
                continue;
            }
            // Survives the way to the planner function.
            auto bytes = SerializeToBuffer(s.plan);
            auto plan = DeserializeFromBytes<LogicalPlan>(bytes.data(), bytes.size());
            CHECK(plan.root_split.has_value());
            auto physical = PlanNext(plan, cfg).unwrap();
            CHECK(plan.Done());
            const auto &split = physical->stages[physical->root_idx]->pipeline.output_split;
            CHECK(split.partitions == 4);
            CHECK(split.key_columns == std::vector<uint32_t>{1});
            read++;
        }
    }
    CHECK(read == 2);
}

TEST_CASE("subtrees: a node several subtrees read is computed once") {
    Builder b;
    auto shared = b.Join(b.Scan("t"), b.Scan("u"));
    auto left = b.Join(shared, b.Scan("v"));
    auto right = b.Join(shared, b.Scan("w"));
    b.Join(left, right);
    auto subtrees = CutAfterScans(b, AdaptiveConfig());
    CHECK(subtrees.size() == 4);
    const std::string set = subtrees[0].result_set;
    int readers = 0;
    for (size_t i = 1; i < subtrees.size(); i++) {
        const auto sets = StoredSets(subtrees[i].plan);
        readers += std::count(sets.begin(), sets.end(), set);
    }
    CHECK(readers == 2);
}

TEST_CASE("subtrees: a chain is only cut below a set that arrives much later") {
    for (const uint64_t late_rows : {100u, 1000u}) {
        Builder b;
        auto chain = b.Join(b.Join(b.Scan("t"), b.Scan("u")), b.Scan("v"));
        const NodeId late = b.Scan("late");
        b.plan.SetEstimatedRows(late, late_rows);
        b.Join(chain, late);
        const PlannerConfig cfg = AdaptiveConfig();
        auto subtrees = CutAfterScans(b, cfg);
        CHECK(subtrees.size() == (late_rows == 1000 ? 2 : 1));
        if (subtrees.size() == 2) {
            CHECK(StoredSets(subtrees[0].plan).size() == 3); // not `late`
            CHECK(StoredSets(subtrees[1].plan).size() == 2);
        }
        // Once every set is complete, there is nothing to wait for.
        for (const auto &set : StoredSets(b.plan)) {
            b.plan.SetRuntimeStats(set, RuntimeStats{100, 0}).unwrap();
        }
        CHECK(CutSubtrees(b.plan, cfg).unwrap().size() == 1);
    }
}

TEST_CASE("subtrees: a late set counts with the estimate of the rename above its scan") {
    Builder b;
    auto chain = b.Join(b.Join(b.Scan("t"), b.Scan("u")), b.Scan("v"));
    const NodeId scan = b.Scan("late");
    b.plan.SetEstimatedRows(scan, std::nullopt);
    const NodeId late = b.plan.AddRename(scan);
    b.plan.SetEstimatedRows(late, 1000);
    b.Join(chain, late);
    auto subtrees = CutAfterScans(b, AdaptiveConfig());
    CHECK(subtrees.size() == 2);
    CHECK(StoredSets(subtrees[0].plan).size() == 3); // not `late`
}

TEST_CASE("subtrees: a plan with scans left to run isn't cut") {
    Builder b;
    auto left = b.Join(b.Scan("t"), b.Scan("u"));
    b.Join(left, b.Join(b.Scan("v"), b.Scan("w")));
    CHECK(CutSubtrees(b.plan, AdaptiveConfig()).unwrap().size() == 1);
}

TEST_CASE("subtrees: an input computed on the way to the other one isn't cut off") {
    Builder b;
    auto j = b.Join(b.Scan("t"), b.Scan("u"));
    b.Join(j, b.SumBy(j, 0));
    CHECK(CutAfterScans(b, AdaptiveConfig()).size() == 1);
}

// --- estimates ----------------------------------------------------------------------------

TEST_CASE("estimates: a stored set's measured rows rescale the estimates of its readers") {
    Builder b;
    const NodeId f = b.Filter(b.Scan("t"), 0, 1);
    b.plan.SetEstimatedRows(f, 50);
    const NodeId small = b.SumBy(f, 0);
    b.plan.SetEstimatedRows(small, 20);
    const NodeId large = b.SumBy(f, 1, 0); // 100 groups estimated
    b.CrossProduct(small, large);
    b.plan.Materialize(f, MaterializedInput{"out_0", {}, 1, std::nullopt, 50});
    b.plan.SetRuntimeStats("out_0", RuntimeStats{500, 0}).unwrap();

    RescaleEstimates(b.plan);
    CHECK(b.plan[small].estimated_rows == 200u); // 10x
    CHECK(b.plan[large].estimated_rows == 500u); // 10x, but no more groups than input rows
    CHECK(b.plan[f].AsMaterialized().assumed_rows == 500u);
    RescaleEstimates(b.plan); // the correction is applied once
    CHECK(b.plan[small].estimated_rows == 200u);
    CHECK(b.plan[large].estimated_rows == 500u);
}

TEST_CASE("estimates: a join scales with the sides whose rows it keeps") {
    Builder b;
    const NodeId l = b.Scan("l");
    const NodeId r = b.Scan("r");
    const NodeId inner = b.Join(l, r);
    const NodeId semi = b.Join(l, r, JoinKind::SEMI);
    b.plan.SetEstimatedRows(semi, 50);
    const NodeId right_semi = b.Join(l, r, JoinKind::RIGHT_SEMI);
    b.plan.SetEstimatedRows(right_semi, 50);
    b.CrossProduct(b.CrossProduct(inner, semi), right_semi);
    b.plan.Materialize(l, MaterializedInput{"out_l", {}, 1, std::nullopt, 100});
    b.plan.Materialize(r, MaterializedInput{"out_r", {}, 1, std::nullopt, 100});
    b.plan.SetRuntimeStats("out_l", RuntimeStats{1000, 0}).unwrap(); // 10x
    b.plan.SetRuntimeStats("out_r", RuntimeStats{300, 0}).unwrap();  // 3x

    RescaleEstimates(b.plan);
    CHECK(b.plan[inner].estimated_rows == 3000u);
    CHECK(b.plan[semi].estimated_rows == 500u);
    CHECK(b.plan[right_semi].estimated_rows == 150u);
}

TEST_CASE("estimates: fewer dimension rows than estimated don't lower a join's estimate") {
    // As q97: 20% of `date_dim` estimated, 0.5% measured, but the join already counts a fifth of the
    // sales, which only reference a few years of the dimension.
    Builder b;
    const NodeId fact = b.Scan("fact");
    b.plan.SetEstimatedRows(fact, 28'800'000);
    const NodeId dim = b.Scan("dim");
    b.plan.SetEstimatedRows(dim, 14'609);
    const NodeId shrunk = b.Join(fact, dim);
    b.plan.SetEstimatedRows(shrunk, 5'760'000);
    const NodeId grown = b.Join(dim, fact); // the larger side on the right: same rule
    b.plan.SetEstimatedRows(grown, 5'760'000);
    b.CrossProduct(shrunk, grown);
    b.plan.Materialize(fact, MaterializedInput{"out_f", {}, 1, std::nullopt, 28'800'000});
    b.plan.Materialize(dim, MaterializedInput{"out_d", {}, 1, std::nullopt, 14'609});
    b.plan.SetRuntimeStats("out_f", RuntimeStats{28'800'000, 0}).unwrap();
    b.plan.SetRuntimeStats("out_d", RuntimeStats{365, 0}).unwrap();

    RescaleEstimates(b.plan);
    CHECK(b.plan[shrunk].estimated_rows == 5'760'000u);
    CHECK(b.plan[grown].estimated_rows == 5'760'000u);

    // More dimension rows than estimated still raise it.
    b.plan.Materialize(dim, MaterializedInput{"out_d", {}, 1, RuntimeStats{29'218, 0}, 14'609});
    RescaleEstimates(b.plan);
    CHECK(b.plan[shrunk].estimated_rows == 11'520'000u);
}

TEST_CASE("estimates: without measured rows nothing changes") {
    Builder b;
    const NodeId agg = b.SumBy(b.Join(b.Scan("t"), b.Scan("u")), 0);
    b.plan.SetEstimatedRows(agg, 7);
    RescaleEstimates(b.plan);
    CHECK(b.plan[agg].estimated_rows == 7u);
}

// --- dynamic filter taps ------------------------------------------------------------------

TEST_CASE("stages: a dynamic filter links its build stage to the target leaf") {
    Builder b;
    auto t = b.Scan("t");
    auto u = b.Scan("u");
    b.Join(t, u);
    b.plan.dynamic_filters.push_back({u, b.Id(u, 0), t, b.Id(t, 0), 0, I32(), 16, 0, false});
    auto plan = b.Lower();

    const Stage &t_stage = *LeafOf(*plan, "t");
    const Stage &u_stage = *LeafOf(*plan, "u");
    auto taps = Taps(u_stage);
    CHECK(taps.size() == 1);
    CHECK(taps[0]->column == 0);
    CHECK(taps[0]->max_values == 16);
    CHECK(u_stage.dynamic_filter_outputs == std::vector<uint32_t>{taps[0]->filter_id});
    CHECK(t_stage.dynamic_filter_inputs.size() == 1);
    CHECK(t_stage.dynamic_filter_inputs[0].filter_id == taps[0]->filter_id);
    CHECK(t_stage.dynamic_filter_inputs[0].source_stage == u_stage.idx);
    CHECK((t_stage.pipeline.dynamic_filter_probes == std::vector<DynamicFilterProbeSpec>{{taps[0]->filter_id, 0}}));
}

TEST_CASE("stages: filters with the same build node and parameters share one tap") {
    Builder b;
    auto t1 = b.Scan("t1");
    auto t2 = b.Scan("t2");
    auto u = b.Scan("u");
    auto j1 = b.Join(t1, u);
    auto j2 = b.Join(t2, u);
    b.Join(j1, j2);
    b.plan.dynamic_filters.push_back({u, b.Id(u, 0), t1, b.Id(t1, 0), 0, I32(), 16, 0, false});
    b.plan.dynamic_filters.push_back({u, b.Id(u, 0), t2, b.Id(t2, 0), 0, I32(), 16, 0, false});
    b.plan.dynamic_filters.push_back({u, b.Id(u, 0), t2, b.Id(t2, 0), 0, I32(), 0, 0, false}); // own tap
    auto plan = b.Lower();

    CHECK(Taps(*LeafOf(*plan, "u")).size() == 2);
    const auto &in1 = LeafOf(*plan, "t1")->dynamic_filter_inputs;
    const auto &in2 = LeafOf(*plan, "t2")->dynamic_filter_inputs;
    CHECK(in1.size() == 1);
    CHECK(in2.size() == 2);
    CHECK(in1[0].filter_id == in2[0].filter_id);
    CHECK(in2[1].filter_id != in2[0].filter_id);
}

int main() {
    return plume_test::RunAll();
}
