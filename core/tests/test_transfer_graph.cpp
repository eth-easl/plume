#include "test_util.hpp"

#include "plume/execution/operators/dynamic_filter.hpp"
#include "plume/execution/operators/filter.hpp"
#include "plume/execution/operators/join.hpp"
#include "plume/expression/expression.hpp"
#include "plume/plan/dynamic_filter_candidates.hpp"
#include "plume/plan/logical_plan.hpp"
#include "plume/plan/planner.hpp"
#include "plume/plan/planner_passes.hpp"
#include "plume/plan/transfer/join_graph.hpp"
#include "plume/plan/transfer/relation.hpp"

#include "duckdb/common/types/value.hpp"

#include <algorithm>

using namespace plume;
using namespace plume::plan;
using namespace plume::plan::transfer;
using namespace plume::exec;
using namespace plume::expr;
using duckdb::ExpressionType;
using duckdb::Value;

namespace {

ColumnType I32() { return {TypeId::INT32}; }

// Every table has two INT32 key columns (a, b).
Schema TwoColumns() { return Schema{{{"a", I32(), true}, {"b", I32(), true}}}; }

// A remote parquet source without row group statistics (never prunable).
std::shared_ptr<const SourceDescriptor> FakeParquet(std::string name, uint64_t rows) {
    auto source = std::make_shared<SourceDescriptor>();
    source->type = SourceType::REMOTE_PARQUET;
    source->paths = {"fake://" + name + ".parquet"};
    source->name = std::move(name);
    source->schema = TwoColumns();
    source->cardinality = rows;
    source->file_row_groups = {0};
    return source;
}

// A local table: it may send filters but never receives them.
std::shared_ptr<const SourceDescriptor> FakeLocal(std::string name) {
    auto source = std::make_shared<SourceDescriptor>();
    source->name = std::move(name);
    source->schema = TwoColumns();
    return source;
}

std::shared_ptr<FilterTemplate> EqFilter(int32_t k) {
    auto pred = ExprNode::Comparison(ExpressionType::COMPARE_EQUAL, ExprNode::Reference(1, I32()),
                                     ExprNode::Constant(Value::INTEGER(k), I32()));
    return std::make_shared<FilterTemplate>(std::move(pred));
}

// Builds a logical plan; the last node built becomes the root.
struct Graph {
    LogicalPlan plan;
    int32_t next_constant = 0;

    NodeId Parquet(const std::string &name, uint64_t rows, uint64_t estimate) {
        return Scan(FakeParquet(name, rows), estimate);
    }
    NodeId Local(const std::string &name, uint64_t estimate) {
        return Scan(FakeLocal(name), estimate);
    }
    // A filter on column 1 (each a different constant).
    NodeId Filter(NodeId src, uint64_t estimate) {
        return Estimated(plan.AddOperator(src, EqFilter(next_constant++), plan[src].OutputSchema()).unwrap(), estimate);
    }
    // A join of `left` (probe) and `right` (build) on the given key positions.
    NodeId Join(NodeId left, NodeId right, JoinKind kind, std::vector<uint32_t> lk, std::vector<uint32_t> rk,
                bool match_null = false) {
        auto t = std::make_shared<JoinTemplate>(lk, rk, plan[right].OutputSchema(), kind);
        t->keys_match_null.assign(lk.size(), match_null);
        return Root(plan.AddJoin(left, right, std::move(t)).unwrap());
    }
    NodeId Join(NodeId left, NodeId right, uint32_t lk = 0, uint32_t rk = 0) {
        return Join(left, right, JoinKind::INNER, {lk}, {rk});
    }

    // The relation column at `position` of the relation topped by `top`.
    RelationColumn Col(const RelationSet &rels, NodeId top, uint32_t position) const {
        auto r = rels.FindByTop(top);
        CHECK(r.has_value());
        return {*r, plan[top].columns[position].id};
    }

private:
    NodeId Scan(std::shared_ptr<const SourceDescriptor> source, uint64_t estimate) {
        auto scan = std::make_shared<ScanSource>();
        scan->source = std::move(source);
        return Estimated(plan.AddScan(std::move(scan), TwoColumns()), estimate);
    }
    NodeId Estimated(NodeId n, uint64_t estimate) {
        plan.SetEstimatedRows(n, estimate);
        return Root(n);
    }
    NodeId Root(NodeId n) {
        plan.root = n;
        return n;
    }
};

uint32_t RelOf(const RelationSet &rels, NodeId top) {
    auto r = rels.FindByTop(top);
    CHECK(r.has_value());
    return *r;
}

bool HasEdge(const std::vector<TransferEdge> &edges, RelationColumn source, RelationColumn target) {
    return std::find(edges.begin(), edges.end(), TransferEdge{source, target}) != edges.end();
}

bool HasClosedEdge(const JoinGraph &graph, RelationColumn source, RelationColumn target) {
    return HasEdge(graph.EdgesFrom(source.relation), source, target);
}

ForwardPassOptions Opts(uint32_t max_depth = 2) {
    ForwardPassOptions o;
    o.max_match_fraction = 0.5;
    o.max_card_fraction = 0.2;
    o.max_depth = max_depth;
    return o;
}

} // namespace

// --- relations ----------------------------------------------------------------------------

TEST_CASE("transfer: a relation is a scan plus its single-input chain, up to the first join") {
    Graph g;
    auto t = g.Parquet("t", 1000, 1000);
    auto b = g.Parquet("b", 1000, 1000);
    auto bf = g.Filter(b, 40);
    g.Join(t, bf);

    auto rels = RelationSet::Discover(g.plan);
    CHECK(rels.size() == 2);
    const Relation &rb = rels[RelOf(rels, bf)];
    CHECK(rb.scan == b);
    CHECK(rb.top == bf);
    CHECK(rb.card == 40); // the chain top's estimate
    CHECK(rb.filterable);
    // Both columns pass the filter unchanged: they map back to the scan.
    auto scan_column = rels.ScanColumnOf(g.Col(rels, bf, 1));
    CHECK(scan_column && scan_column->scan == b && scan_column->scan_column == 1);
    CHECK(rels[RelOf(rels, t)].top == t);
}

TEST_CASE("transfer: a shared scan forks into relations that send but never receive") {
    Graph g;
    auto s = g.Parquet("s", 1000, 1000);
    auto s1 = g.Filter(s, 10);
    auto s2 = g.Filter(s, 500); // the scan now feeds two branches
    auto t = g.Parquet("t", 1000, 1000);
    auto root = g.Join(g.Join(t, s1), s2);
    const NodeId s2_top = g.plan[root].inputs[1]; // s2 renamed: its ids are already on the probe side

    auto rels = RelationSet::Discover(g.plan);
    const Relation &r1 = rels[RelOf(rels, s1)];
    const Relation &r2 = rels[RelOf(rels, s2_top)];
    CHECK(r1.scan == s);
    CHECK(r2.scan == s);
    CHECK(!r1.filterable);
    CHECK(!r2.filterable);
    CHECK(r1.card == 10);
    CHECK(rels[RelOf(rels, t)].filterable);

    // The forked branch's filter still reaches the other scan.
    auto graph = JoinGraph::Build(g.plan, rels);
    bool found = false;
    for (const auto &x : graph.ForwardPass(rels, Opts())) {
        found |= x.edge.source.relation == r1.id && x.edge.target.relation == RelOf(rels, t);
        CHECK(x.edge.target.relation != r1.id && x.edge.target.relation != r2.id);
    }
    CHECK(found);
}

// --- join graph ---------------------------------------------------------------------------

TEST_CASE("transfer: edge directions follow the sides a join drops unmatched rows of") {
    auto edges_of = [](JoinKind kind, bool match_null = false) {
        Graph g;
        auto l = g.Parquet("l", 1000, 1000);
        auto r = g.Parquet("r", 1000, 1000);
        g.Join(l, r, kind, {0}, {0}, match_null);
        auto rels = RelationSet::Discover(g.plan);
        auto graph = JoinGraph::Build(g.plan, rels);
        const RelationColumn lc = g.Col(rels, l, 0), rc = g.Col(rels, r, 0);
        return std::make_pair(HasEdge(graph.JoinEdges(), lc, rc), HasEdge(graph.JoinEdges(), rc, lc));
    };
    // {left filters right, right filters left}
    CHECK((edges_of(JoinKind::INNER) == std::make_pair(true, true)));
    CHECK((edges_of(JoinKind::SEMI) == std::make_pair(true, true)));
    CHECK((edges_of(JoinKind::LEFT) == std::make_pair(true, false)));  // left rows are preserved
    CHECK((edges_of(JoinKind::RIGHT) == std::make_pair(false, true))); // right rows are preserved
    CHECK((edges_of(JoinKind::OUTER) == std::make_pair(false, false)));
    CHECK((edges_of(JoinKind::ANTI) == std::make_pair(false, false)));
    CHECK((edges_of(JoinKind::MARK) == std::make_pair(false, false)));
    // IS NOT DISTINCT FROM: NULL keys match, which a filter would reject.
    CHECK((edges_of(JoinKind::INNER, /*match_null=*/true) == std::make_pair(false, false)));
}

TEST_CASE("transfer: equal keys close transitively, never across a preserved side") {
    // (b JOIN a ON b.0 = a.0) JOIN ... ON c.0 = b.0: a filters c through b.
    {
        Graph g;
        auto a = g.Parquet("a", 1000, 1000);
        auto b = g.Parquet("b", 1000, 1000);
        auto c = g.Parquet("c", 1000, 1000);
        auto ba = g.Join(b, a);
        g.Join(c, ba, 0, /*b.0 in b JOIN a's output*/ 0);
        auto rels = RelationSet::Discover(g.plan);
        auto graph = JoinGraph::Build(g.plan, rels);
        const RelationColumn ac = g.Col(rels, a, 0), cc = g.Col(rels, c, 0);
        CHECK(!HasEdge(graph.JoinEdges(), ac, cc)); // no join between them...
        CHECK(HasClosedEdge(graph, ac, cc));        // ...but transitively
        CHECK(HasClosedEdge(graph, cc, ac));
    }
    // b LEFT JOIN a, then JOIN c on b's key: c reaches b (inner) and a through b, but a never
    // filters the preserved b, so it never reaches c either.
    {
        Graph g;
        auto a = g.Parquet("a", 1000, 1000);
        auto b = g.Parquet("b", 1000, 1000);
        auto c = g.Parquet("c", 1000, 1000);
        auto ba = g.Join(b, a, JoinKind::LEFT, {0}, {0});
        g.Join(c, ba, 0, 0);
        auto rels = RelationSet::Discover(g.plan);
        auto graph = JoinGraph::Build(g.plan, rels);
        const RelationColumn ac = g.Col(rels, a, 0), bc = g.Col(rels, b, 0), cc = g.Col(rels, c, 0);
        CHECK(HasClosedEdge(graph, bc, ac));
        CHECK(!HasClosedEdge(graph, ac, bc));
        CHECK(HasClosedEdge(graph, cc, bc));
        CHECK(HasClosedEdge(graph, cc, ac));
        CHECK(!HasClosedEdge(graph, ac, cc));
    }
}

TEST_CASE("transfer: a scan feeding two consumers receives no edges") {
    Graph g;
    auto t = g.Parquet("t", 1000, 1000);
    auto b = g.Parquet("b", 1000, 1000);
    auto j = g.Join(t, b);
    auto other = g.Filter(t, 10); // a second consumer of the scan t
    g.Join(j, other);
    auto rels = RelationSet::Discover(g.plan);
    auto graph = JoinGraph::Build(g.plan, rels);
    const uint32_t rt = RelOf(rels, t);
    for (const auto &e : graph.JoinEdges()) {
        CHECK(e.target.relation != rt);
    }
}

TEST_CASE("transfer: a key domain is the smallest known domain of its class") {
    Graph g;
    auto fact = g.Parquet("fact", 6'000'000, 6'000'000); // a foreign key: domain = row count
    auto dim = g.Parquet("dim", 10'000, 10'000);         // its primary key
    auto loc = g.Local("loc", 5);                        // unknown domain
    g.Join(g.Join(fact, dim), loc);
    auto rels = RelationSet::Discover(g.plan);
    auto graph = JoinGraph::Build(g.plan, rels);
    const RelationColumn fc = g.Col(rels, fact, 0), dc = g.Col(rels, dim, 0), lc = g.Col(rels, loc, 0);
    CHECK(graph.KeyDomain(fc) == 10'000);
    CHECK(graph.KeyDomain(lc) == 10'000); // loc's own is unknown: it takes the class's
    CHECK(graph.KeyDomain(lc, /*exclude=*/dc) == 6'000'000);
    CHECK(graph.KeyDomain(g.Col(rels, fact, 1)) == 0); // not a join key
}

// --- forward pass -----------------------------------------------------------------------------

TEST_CASE("transfer: a filtered relation filters a larger one, each target column keeps its best") {
    Graph g;
    auto fact = g.Parquet("fact", 100'000, 100'000);
    auto d1 = g.Filter(g.Parquet("d1", 1000, 1000), 100); // keeps 10% of its keys
    auto d2 = g.Filter(g.Local("d2", 1000), 300);         // keeps 30%; local, so d1 cannot filter it
    // fact.0 = d1.0 and fact.0 = d2.0: two offers for one target column.
    g.Join(g.Join(fact, d1), d2, 0, 0);
    auto rels = RelationSet::Discover(g.plan);
    auto graph = JoinGraph::Build(g.plan, rels);
    auto transfers = graph.ForwardPass(rels, Opts());

    const uint32_t rf = RelOf(rels, fact), r1 = RelOf(rels, d1);
    std::vector<Transfer> into_fact;
    for (const auto &x : transfers) {
        if (x.edge.target.relation == rf) {
            into_fact.push_back(x);
        }
    }
    CHECK(into_fact.size() == 1);
    CHECK(into_fact[0].edge.source.relation == r1);
    CHECK(into_fact[0].fraction == 0.1);
    CHECK(into_fact[0].depth == 1);
    // Smaller first: the fact table is scheduled after d1, so it never filters d1.
    for (const auto &x : transfers) {
        CHECK(x.edge.target.relation != r1);
    }
}

TEST_CASE("transfer: an unselective relation sends nothing") {
    Graph g;
    auto fact = g.Parquet("fact", 100'000, 100'000);
    auto dim = g.Parquet("dim", 1000, 1000); // all of its keys
    g.Join(fact, dim);
    auto rels = RelationSet::Discover(g.plan);
    auto graph = JoinGraph::Build(g.plan, rels);
    CHECK(graph.ForwardPass(rels, Opts()).empty());
}

TEST_CASE("transfer: chains of transfers carry filters through relations, capped by depth") {
    // small.0 = mid.0, mid.1 = big.1: small filters mid, mid (filtered) filters big.
    auto run = [](uint32_t max_depth) {
        Graph g;
        auto small = g.Filter(g.Parquet("small", 1000, 1000), 10);
        auto mid = g.Parquet("mid", 1000, 2000);
        auto big = g.Parquet("big", 1000, 100'000);
        auto sm = g.Join(mid, small, 0, 0);
        g.Join(big, sm, 1, /*mid.1*/ 1);
        auto rels = RelationSet::Discover(g.plan);
        auto graph = JoinGraph::Build(g.plan, rels);
        std::vector<std::pair<uint32_t, uint32_t>> pairs;
        for (const auto &x : graph.ForwardPass(rels, Opts(max_depth))) {
            pairs.push_back({x.edge.source.relation, x.edge.target.relation});
        }
        return std::make_tuple(pairs, RelOf(rels, small), RelOf(rels, mid), RelOf(rels, big));
    };
    {
        auto [pairs, small, mid, big] = run(2);
        CHECK(pairs.size() == 2);
        CHECK((std::find(pairs.begin(), pairs.end(), std::make_pair(small, mid)) != pairs.end()));
        CHECK((std::find(pairs.begin(), pairs.end(), std::make_pair(mid, big)) != pairs.end()));
    }
    {
        auto [pairs, small, mid, big] = run(1);
        CHECK(pairs.size() == 1);
        CHECK((pairs[0] == std::make_pair(small, mid)));
    }
}

// --- decisions and lowering ---------------------------------------------------------------

TEST_CASE("transfer: a decided filter taps the source relation's top and links the target scan") {
    Graph g;
    auto t = g.Parquet("t", 100'000, 100'000);
    auto b = g.Parquet("b", 1000, 1000);
    auto bf = g.Filter(b, 50);
    g.Join(t, bf);

    PlannerConfig cfg;
    const std::vector<bool> frontier(g.plan.size(), true);
    auto filters = DecideDynamicFilters(g.plan, FindDynamicFilterCandidates(g.plan), frontier, cfg);
    CHECK(filters.size() == 1);
    CHECK(filters[0].build == bf);
    CHECK(filters[0].target == t);
    CHECK(filters[0].max_values == cfg.dynamic_filter_max_values);
    CHECK(!filters[0].prune); // no row group statistics

    // A target outside the frontier stays undecided.
    std::vector<bool> without_t(g.plan.size(), true);
    without_t[t] = false;
    CHECK(DecideDynamicFilters(g.plan, FindDynamicFilterCandidates(g.plan), without_t, cfg).empty());

    auto plan = PlanStatically(g.plan, cfg).unwrap();
    const Stage *t_stage = nullptr;
    for (const auto &s : plan->stages) {
        if (s->IsLeaf() && static_cast<const LeafStage &>(*s).scan->source->name == "t") {
            t_stage = s.get();
        }
    }
    CHECK(t_stage != nullptr);
    CHECK(t_stage->dynamic_filter_inputs.size() == 1);
    const Stage &b_stage = *plan->stages[t_stage->dynamic_filter_inputs[0].source_stage];
    // The tap follows the filter in the build relation's stage.
    const auto &ops = b_stage.pipeline.operators;
    CHECK(ops.size() >= 2);
    CHECK(dynamic_cast<const FilterTemplate *>(ops[ops.size() - 2].get()) != nullptr);
    CHECK(dynamic_cast<const DynamicFilterBuildTemplate *>(ops.back().get()) != nullptr);
}

// --- estimates ----------------------------------------------------------------------------

TEST_CASE("transfer: rows a dynamic filter pruned don't rescale the estimates of the join it serves") {
    Graph g;
    const NodeId t = g.Parquet("t", 100'000, 100'000);
    const NodeId bf = g.Filter(g.Parquet("b", 1000, 1000), 50);
    const NodeId j = g.Join(t, bf);
    g.plan.SetEstimatedRows(j, 5000); // the join's estimate already counts the filter's selectivity
    PlannerConfig cfg;
    cfg.adaptive = true;
    cfg.adaptive_policy = "scans_first";

    auto r0 = PlanNext(g.plan, cfg).unwrap();
    bool t_filtered = false;
    for (const auto &s : r0->stages) {
        t_filtered |= s->IsLeaf() && static_cast<const LeafStage &>(*s).scan->source->name == "t" &&
                      !s->dynamic_filter_inputs.empty();
    }
    CHECK(t_filtered);
    CHECK(g.plan[t].kind == NodeKind::MATERIALIZED && g.plan[bf].kind == NodeKind::MATERIALIZED);
    CHECK(!g.plan[t].AsMaterialized().assumed_rows); // pruned: compares with no estimate
    CHECK(g.plan[bf].AsMaterialized().assumed_rows == 50u);

    g.plan.SetRuntimeStats(g.plan[t].AsMaterialized().set_ident, RuntimeStats{20'000, 0}).unwrap(); // pruned
    g.plan.SetRuntimeStats(g.plan[bf].AsMaterialized().set_ident, RuntimeStats{100, 0}).unwrap();   // 2x
    RescaleEstimates(g.plan);
    CHECK(g.plan[j].estimated_rows == 10'000u); // only the build side's 2x, not also the pruning's 1/5
}

int main() {
    return plume_test::RunAll();
}
