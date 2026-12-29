#include "duckdb.hpp"
#include "abi_mock.hpp"
#include "mock_runtime.hpp"
#include "test_util.hpp"

#include "plume/catalog/catalog.hpp"
#include "plume/catalog/composition_inputs.hpp"
#include "plume/catalog/parquet.hpp"
#include "plume/catalog/plume_remote.hpp"
#include "plume/catalog/remote_resolver.hpp"
#include "plume/catalog/source_scan.hpp"
#include "plume/common/serial.hpp"
#include "plume/dandelion/composition.hpp"
#include "plume/execution/operators/aggregate.hpp"
#include "plume/execution/operators/dynamic_filter.hpp"
#include "plume/execution/operators/join.hpp"
#include "plume/execution/pipeline.hpp"
#include "plume/functions/planner.hpp"
#include "plume/memory/adapter.hpp"
#include "plume/parquet/parquet.hpp"
#include "plume/parser/converter.hpp"
#include "plume/plan/physical_plan.hpp"
#include "plume/plan/planner.hpp"

#include "duckdb/common/types/data_chunk.hpp"

#include <algorithm>
#include <cstring>
#include "duckdb/common/string_util.hpp"

#include <filesystem>
#include <map>
#include <set>
#include <string>
#include <vector>

using namespace plume;
using namespace plume::catalog;
using namespace plume::client;
using namespace plume::parser;
using namespace plume::plan;

namespace {

// Render one result row (a DuckDB DataChunk row) as a tab-joined string using
// DuckDB's own Value formatting, so Plume's and DuckDB's outputs format alike.
std::string RowString(duckdb::DataChunk &chunk, duckdb::idx_t row) {
    std::string s;
    for (duckdb::idx_t c = 0; c < chunk.ColumnCount(); c++) {
        if (c > 0) {
            s += '\t';
        }
        s += chunk.GetValue(c, row).ToString();
    }
    return s;
}

// Decode the mock runtime's output blocks into row strings.
std::vector<std::string> PlumeRows(const BlockSet &blocks) {
    std::vector<std::string> rows;
    for (auto &b : blocks) {
        Schema schema;
        auto chunks =
            memory::ImportBlockChunks(const_cast<uint8_t *>(b.data()), b.size(), schema).unwrap();
        for (auto &c : chunks) {
            for (duckdb::idx_t r = 0; r < c->size(); r++) {
                rows.push_back(RowString(*c, r));
            }
        }
    }
    return rows;
}

// Run a query directly in DuckDB and collect its rows.
std::vector<std::string> DuckRows(duckdb::Connection &con, const std::string &sql) {
    auto result = con.Query(sql);
    if (result->HasError()) {
        throw std::runtime_error("duckdb query failed: " + result->GetError());
    }
    std::vector<std::string> rows;
    while (auto chunk = result->Fetch()) {
        for (duckdb::idx_t r = 0; r < chunk->size(); r++) {
            rows.push_back(RowString(*chunk, r));
        }
    }
    return rows;
}

// Build a PlannerConfig from the handful of knobs these tests vary; projection/
// filter pushdown stay at their (enabled) default since no in-memory-table test
// needs to toggle them.
PlannerConfig Cfg(bool pre_aggregate, uint32_t max_splits = 1, uint64_t target_rows_per_split = 1u << 20) {
    PlannerConfig cfg;
    cfg.early_aggregation = pre_aggregate;
    cfg.max_splits = max_splits;
    cfg.target_rows_per_split = target_rows_per_split;
    return cfg;
}

// Compare Plume's result to DuckDB's. When `ordered` is false (no ORDER BY) the
// rows are compared as multisets.
// The blocks of a stage's output, all partitions concatenated.
BlockSet Flatten(const PartitionedBlocks &parts) {
    BlockSet out;
    for (const auto &[p, blocks] : parts) {
        out.insert(out.end(), blocks.begin(), blocks.end());
    }
    return out;
}

template <class T>
T RoundTrip(const T &value) {
    auto bytes = SerializeToBuffer(value);
    return DeserializeFromBytes<T>(bytes.data(), bytes.size());
}

// What an adaptive run planned.
struct AdaptiveRun {
    uint32_t rounds = 0; // the most rounds planned one after the other
    size_t subtrees = 0; // planned besides the plans' last ones
};

// Plans and runs the rest of `plan`, reading the sets `stats` describes; returns its result. Every
// subtree is planned from a deserialized copy, as in the planner function, and learns only the size of
// the sets it reads. Its result is stored under `result_set` if it has one.
BlockSet RunRest(MockRuntime &runtime, LogicalPlan plan, const PlannerConfig &cfg,
                 std::map<std::string, RuntimeStats> &stats, const std::string &result_set, AdaptiveRun &run) {
    for (NodeId n : std::vector<NodeId>(plan.TopologicalOrder())) {
        if (plan[n].kind == NodeKind::MATERIALIZED) {
            const std::string set = plan[n].AsMaterialized().set_ident;
            plan.SetRuntimeStats(set, stats.at(set)).unwrap();
        }
    }
    auto stages = PlanNext(plan, cfg).unwrap();
    run.rounds = std::max(run.rounds, plan.aqe_round);
    runtime.RunRound(*stages);
    for (size_t s : stages->output_stages) {
        stats[stages->OutputName(s)] = runtime.StatsOf(s);
    }
    if (plan.Done()) {
        if (!result_set.empty()) {
            runtime.StoreOutput(stages->root_idx, result_set);
            stats[result_set] = runtime.StatsOf(stages->root_idx);
        }
        return Flatten(runtime.StageOutput(stages->root_idx));
    }
    BlockSet result;
    const auto subtrees = CutSubtrees(plan, cfg).unwrap();
    run.subtrees += subtrees.size() - 1;
    for (const Subtree &subtree : subtrees) {
        const bool last = &subtree == &subtrees.back();
        result = RunRest(runtime, RoundTrip(subtree.plan), RoundTrip(cfg), stats,
                         last ? result_set : subtree.result_set, run);
    }
    return result;
}

// Runs `sql` planned adaptively on the mock runtime.
BlockSet RunAdaptive(duckdb::Connection &con, const std::string &sql, PlannerConfig cfg, uint32_t *rounds = nullptr,
                     size_t *subtrees = nullptr) {
    cfg.adaptive = true;
    MockRuntime runtime(con);
    std::map<std::string, RuntimeStats> stats;
    AdaptiveRun run;
    BlockSet result = RunRest(runtime, BuildLogicalPlan(con, sql, cfg).unwrap(), cfg, stats, "", run);
    if (rounds) {
        *rounds = run.rounds;
    }
    if (subtrees) {
        *subtrees = run.subtrees;
    }
    return result;
}

void ExpectMatch(duckdb::Connection &con, const std::string &sql, bool ordered,
                 const SourceCatalog &sources = {}, bool pre_aggregate = true, uint32_t max_splits = 1,
                 uint64_t target_rows_per_split = 1u << 20, bool adaptive = false, bool subtrees = true) {
    PlannerConfig cfg = Cfg(pre_aggregate, max_splits, target_rows_per_split);
    cfg.adaptive_subtrees = subtrees;
    std::vector<std::string> plume_rows;
    if (adaptive) {
        plume_rows = PlumeRows(RunAdaptive(con, sql, cfg));
    } else {
        auto plan = BuildPhysicalPlan(con, sql, cfg).unwrap();
        MockRuntime runtime(con);
        plume_rows = PlumeRows(runtime.Run(*plan));
    }
    auto duck_rows = DuckRows(con, sql);

    if (!ordered) {
        std::sort(plume_rows.begin(), plume_rows.end());
        std::sort(duck_rows.begin(), duck_rows.end());
    }
    if (plume_rows != duck_rows) {
        std::string msg = "result mismatch for: " + sql + "\n  plume (" + std::to_string(plume_rows.size()) +
                          " rows):\n";
        for (auto &r : plume_rows) {
            msg += "    " + r + "\n";
        }
        msg += "  duckdb (" + std::to_string(duck_rows.size()) + " rows):\n";
        for (auto &r : duck_rows) {
            msg += "    " + r + "\n";
        }
        throw plume_test::Failure{msg};
    }
}

duckdb::Connection MakeDb(duckdb::DuckDB &db) {
    duckdb::Connection con(db);
    con.Query("CREATE TABLE orders(o_id INTEGER, cust INTEGER, amount INTEGER, region VARCHAR)");
    con.Query("INSERT INTO orders VALUES "
              "(1, 10, 100, 'east'), (2, 10, 50, 'east'), (3, 20, 30, 'west'), "
              "(4, 30, 70, 'west'), (5, 20, 25, 'east'), (6, 10, 0, 'north'), "
              "(7, 30, 12, 'south'), (8, 40, 200, 'west')");
    con.Query("CREATE TABLE customers(c_id INTEGER, name VARCHAR, tier INTEGER)");
    con.Query("INSERT INTO customers VALUES "
              "(10, 'alice', 1), (20, 'bob', 2), (30, 'carol', 1), (50, 'dave', 3)");
    con.Query("CREATE TABLE tiers(t_id INTEGER, label VARCHAR)");
    con.Query("INSERT INTO tiers VALUES (1, 'gold'), (2, 'silver'), (3, 'bronze')");
    return con;
}

// --- dynamic filter (join build -> remote parquet probe scan pruning) helpers ----------

// A resolved (schema + cardinality already set) fake REMOTE_PARQUET source, so tests can
// exercise Converter's dynamic-filter attachment without a real remote fetch/resolve.
struct FakeRemoteOrders : RemoteParquetDataSource {
    // `cust_ranges`: per row group [min, max] footer statistics of "cust" (none if empty).
    explicit FakeRemoteOrders(uint64_t card, const std::vector<std::pair<int32_t, int32_t>> &cust_ranges = {}) {
        name = "remote_orders";
        schema = Schema{{{"o_id", {TypeId::INT32}, false}, {"cust", {TypeId::INT32}, false}}};
        cardinality_total = card;
        // Never actually parsed by these tests (Resolve() is stubbed out below), but
        // BuildParquetPrepareInputs/BuildParquetStageInputs index into paths/footer_bytes
        // 1:1, so they need to be present and the same size.
        paths = {"fake://remote_orders.parquet"};
        footer_bytes = {{0}};
        parquet::FileMeta meta;
        meta.schema = *schema;
        for (auto [lo, hi] : cust_ranges) {
            auto stat = [](int32_t v) {
                std::vector<uint8_t> b(4);
                std::memcpy(b.data(), &v, 4);
                return b;
            };
            parquet::RowGroupMeta rg;
            rg.columns.resize(2);
            rg.columns[1].stats.has_min = rg.columns[1].stats.has_max = true;
            rg.columns[1].stats.min_value = stat(lo);
            rg.columns[1].stats.max_value = stat(hi);
            meta.row_groups.push_back(rg);
        }
        metadata.push_back(std::move(meta));
    }
    Result<void> Resolve(const RemoteResolver &) override { return Ok(); }
};

// A fresh in-memory DB with a small local `customers` table and `remote_orders` registered
// as a plume_remote(...) source of `orders_cardinality` estimated rows.
duckdb::Connection MakeRemoteJoinDb(duckdb::DuckDB &db, uint64_t orders_cardinality,
                                    const std::vector<std::pair<int32_t, int32_t>> &cust_ranges = {},
                                    std::shared_ptr<DataSource> extra_source = nullptr) {
    duckdb::Connection con(db);
    con.Query("CREATE TABLE customers(cust INTEGER, name VARCHAR)");
    con.Query("INSERT INTO customers VALUES (1, 'alice'), (2, 'bob')");

    auto catalog_ptr = std::make_shared<SourceCatalog>();
    CHECK(catalog_ptr->Add(std::make_shared<FakeRemoteOrders>(orders_cardinality, cust_ranges)).is_ok());
    if (extra_source) {
        CHECK(catalog_ptr->Add(std::move(extra_source)).is_ok());
    }
    auto registry = duckdb::make_shared_ptr<PlumeRemoteInfo>();
    registry->catalog = catalog_ptr;
    RegisterPlumeRemote(con, std::move(registry));
    return con;
}

const LeafStage *FindLeaf(const PhysicalPlan &plan, const std::string &source_name) {
    for (auto &s : plan.stages) {
        if (!s->IsLeaf()) continue;
        auto *leaf = static_cast<const LeafStage *>(s.get());
        if (leaf->scan->data_source->name == source_name) {
            return leaf;
        }
    }
    return nullptr;
}

size_t CountLeaves(const PhysicalPlan &plan, DataSourceType type) {
    size_t n = 0;
    for (auto &s : plan.stages) {
        if (s->IsLeaf() && static_cast<const LeafStage &>(*s).scan->data_source->type == type) {
            n++;
        }
    }
    return n;
}

// Every stage's serialized pipeline template: BuildDandelionComposition names each
// one `st_<idx>` in the DSL, so pull those names back out via
// ParseCompositionInputNames and match them 1:1 against comp.in_sets.
std::vector<const dandelion::BinaryData *> StageTemplates(const dandelion::DandelionComposition &comp) {
    auto names = dandelion::ParseCompositionInputNames(comp).unwrap();
    CHECK(names.size() == comp.in_sets.size());
    std::vector<const dandelion::BinaryData *> out;
    for (size_t i = 0; i < names.size() && i < comp.in_sets.size(); i++) {
        if (names[i].rfind("st_", 0) == 0 && !comp.in_sets[i].empty()) {
            out.push_back(&comp.in_sets[i][0].data);
        }
    }
    return out;
}

// The pipeline's DynamicFilterBuildTemplates.
std::vector<const exec::DynamicFilterBuildTemplate *> DynamicFilterBuilds(const Stage &stage) {
    std::vector<const exec::DynamicFilterBuildTemplate *> out;
    for (auto &op : stage.pipeline.operators) {
        if (auto *d = dynamic_cast<exec::DynamicFilterBuildTemplate *>(op.get())) {
            out.push_back(d);
        }
    }
    return out;
}

// The pipeline's DynamicFilterBuildTemplate of filter `filter_id`, or nullptr.
const exec::DynamicFilterBuildTemplate *FindDynamicFilterBuild(const Stage &stage, uint32_t filter_id) {
    for (auto *d : DynamicFilterBuilds(stage)) {
        if (d->filter_id == filter_id) {
            return d;
        }
    }
    return nullptr;
}

// The leaf's only dynamic filter input.
const DynamicFilterInput &OnlyDynFilter(const LeafStage *leaf) {
    CHECK(leaf != nullptr);
    CHECK(leaf->dynamic_filter_inputs.size() == 1);
    return leaf->dynamic_filter_inputs[0];
}

bool HasDynFilter(const LeafStage *leaf) {
    CHECK(leaf != nullptr);
    return leaf->ConsumesDynFilter();
}

} // namespace

TEST_CASE("e2e: projection + filter") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    ExpectMatch(con, "SELECT o_id, amount FROM orders WHERE amount > 20", false);
}

TEST_CASE("e2e: group by aggregate") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    ExpectMatch(con, "SELECT region, sum(amount), count(*), min(amount), max(amount) "
                     "FROM orders GROUP BY region",
                false);
}

TEST_CASE("e2e: global aggregate") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    ExpectMatch(con, "SELECT sum(amount), avg(amount), count(*) FROM orders", false);
}

TEST_CASE("e2e: order by + limit") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    ExpectMatch(con, "SELECT o_id, amount FROM orders ORDER BY amount DESC, o_id LIMIT 4", true);
}

// Two-phase (pre-)aggregation: each algebraic aggregate is partially aggregated in
// the producing stage and combined after the shuffle. Run every aggregate kind
// with both pre_aggregate on (default) and off, asserting both match DuckDB.
TEST_CASE("e2e: grouped aggregate decompositions (pre-aggregate on and off)") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    // sum/count(*)/avg/min/max in one query, plus count(col) separately (DuckDB's
    // resolver mis-binds count(*) and count(col) together, independent of Plume).
    for (const char *sql :
         {"SELECT region, sum(amount), count(*), avg(amount), min(amount), max(amount) "
          "FROM orders GROUP BY region",
          "SELECT region, count(amount), sum(amount) FROM orders GROUP BY region"}) {
        ExpectMatch(con, sql, /*ordered=*/false, {}, /*pre_aggregate=*/true);
        ExpectMatch(con, sql, /*ordered=*/false, {}, /*pre_aggregate=*/false);
    }
}

TEST_CASE("e2e: global aggregate decompositions (pre-aggregate on and off)") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    for (const char *sql :
         {"SELECT sum(amount), count(*), avg(amount), min(amount), max(amount) FROM orders",
          "SELECT count(amount), sum(amount) FROM orders"}) {
        ExpectMatch(con, sql, /*ordered=*/false, {}, /*pre_aggregate=*/true);
        ExpectMatch(con, sql, /*ordered=*/false, {}, /*pre_aggregate=*/false);
    }
}

// Decimal sum/avg must at least *decompose* without tripping over DuckDB's unbound
// decimal-sum return type (an unset width/scale used to crash FromLogicalType). The
// shape TPC-H Q1 hits. (Decimal aggregate *execution* needs an aggregate bind the
// instance-free engine doesn't run, so this is a plan-build check only.)
TEST_CASE("structure: decimal aggregate decompositions build (pre-aggregate on and off)") {
    duckdb::DuckDB db(nullptr);
    duckdb::Connection con(db);
    con.Query("CREATE TABLE li(flag VARCHAR, qty DECIMAL(15,2), price DECIMAL(15,2), disc DECIMAL(15,2))");
    const char *sql = "SELECT flag, sum(qty), sum(price * (1 - disc)), avg(qty), avg(disc), "
                      "min(price), max(price), count(*) FROM li GROUP BY flag";
    for (bool pa : {true, false}) {
        CHECK(BuildPhysicalPlan(con, sql, Cfg(pa)).is_ok());
    }
}

// avg(DECIMAL) must come out correctly scaled even without pre-aggregation. The
// single-phase aggregate runs DuckDB's decimal avg, whose Finalize descales by the
// AverageDecimalBindData that ResolveAggregateFunction builds through the contextless
// bind; if that bind data were dropped the result would come back 10^scale too large.
TEST_CASE("e2e: decimal avg (pre-aggregate on and off)") {
    duckdb::DuckDB db(nullptr);
    duckdb::Connection con(db);
    con.Query("CREATE TABLE li(flag VARCHAR, qty DECIMAL(15,2))");
    con.Query("INSERT INTO li VALUES ('A', 17.50), ('A', 22.00), ('A', 8.25), "
              "('B', 5.00), ('B', 100.00)");
    const char *sql = "SELECT flag, avg(qty), sum(qty), count(*) FROM li GROUP BY flag";
    ExpectMatch(con, sql, /*ordered=*/false, {}, /*pre_aggregate=*/true);
    ExpectMatch(con, sql, /*ordered=*/false, {}, /*pre_aggregate=*/false);
}

// count(*) references no column; DuckDB keeps a dummy column for it, but Plume's
// pre-aggregation makes it a partial count so nothing extra crosses the shuffle.
TEST_CASE("e2e: count(*) over a join, group by (pre-aggregate on and off)") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    const char *sql = "SELECT c.name, count(*) FROM orders o JOIN customers c "
                      "ON o.cust = c.c_id GROUP BY c.name";
    ExpectMatch(con, sql, /*ordered=*/false, {}, /*pre_aggregate=*/true);
    ExpectMatch(con, sql, /*ordered=*/false, {}, /*pre_aggregate=*/false);
}

TEST_CASE("e2e: inner join") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    ExpectMatch(con,
                "SELECT o.o_id, c.name, o.amount FROM orders o JOIN customers c ON o.cust = c.c_id",
                false);
}

TEST_CASE("e2e: join then group by") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    ExpectMatch(con,
                "SELECT c.name, sum(o.amount) FROM orders o JOIN customers c ON o.cust = c.c_id "
                "GROUP BY c.name",
                false);
}

TEST_CASE("e2e: arithmetic projection + CASE") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    ExpectMatch(con,
                "SELECT o_id, amount * 2 + 1 AS adj, "
                "CASE WHEN amount > 50 THEN 'big' ELSE 'small' END AS bucket "
                "FROM orders",
                false);
}

TEST_CASE("e2e: filter on varchar + BETWEEN") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    ExpectMatch(con, "SELECT o_id, region FROM orders WHERE region = 'west' AND amount BETWEEN 20 AND 100",
                false);
}

TEST_CASE("e2e: IN predicate (optional scan filter skipped, OR filter applied)") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    ExpectMatch(con, "SELECT o_id, region FROM orders WHERE region IN ('west', 'south')", false);
}

TEST_CASE("e2e: multi-key group by with having-style filter") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    ExpectMatch(con,
                "SELECT region, cust, sum(amount) AS s FROM orders GROUP BY region, cust HAVING sum(amount) > 20",
                false);
}

TEST_CASE("e2e: join with downstream filter + projection") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    ExpectMatch(con,
                "SELECT c.name, o.amount FROM orders o JOIN customers c ON o.cust = c.c_id "
                "WHERE c.tier = 1 AND o.amount > 10",
                false);
}

TEST_CASE("e2e: three-table join (two join stages)") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    ExpectMatch(con,
                "SELECT o.o_id, c.name, t.label FROM orders o "
                "JOIN customers c ON o.cust = c.c_id "
                "JOIN tiers t ON c.tier = t.t_id",
                false);
}

TEST_CASE("e2e: cross join (explicit CROSS JOIN, no condition)") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    ExpectMatch(con, "SELECT o.o_id, t.label FROM orders o CROSS JOIN tiers t", false);
}

TEST_CASE("e2e: cross join (comma FROM with no correlating predicate)") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    // No WHERE at all — DuckDB plans this as LOGICAL_CROSS_PRODUCT, not a
    // LogicalComparisonJoin with empty conditions (unlike the comma-FROM-with-a-
    // WHERE-equi-condition case, which is a real equi join).
    ExpectMatch(con, "SELECT o.o_id, t.label FROM orders o, tiers t", false);
}

TEST_CASE("e2e: cross join with a residual (non-equi) filter downstream") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    ExpectMatch(con, "SELECT o.o_id, t.label FROM orders o CROSS JOIN tiers t WHERE o.amount > t.t_id * 10", false);
}

TEST_CASE("e2e: cross join column order is preserved regardless of which side is bigger") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    // `tiers` (3 rows) is written first, `orders` (8 rows) second — the bigger
    // relation still ends up on the probe side internally (see the composition
    // test below), but SELECT * must reflect tiers++orders, the SQL order.
    ExpectMatch(con, "SELECT * FROM tiers t CROSS JOIN orders o", false);
    ExpectMatch(con, "SELECT * FROM orders o CROSS JOIN tiers t", false);
}

TEST_CASE("e2e: join + filter + group by + order + limit") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    ExpectMatch(con,
                "SELECT t.label, sum(o.amount) AS total FROM orders o "
                "JOIN customers c ON o.cust = c.c_id "
                "JOIN tiers t ON c.tier = t.t_id "
                "WHERE o.amount > 10 GROUP BY t.label ORDER BY total DESC LIMIT 2",
                true);
}

namespace {

bool Contains(const std::string &haystack, const std::string &needle) {
    return haystack.find(needle) != std::string::npos;
}

// `keyed` and `anyKeyed` are both valid sharding keywords (group by key; `anyKeyed`
// additionally allows combining groups, `keyed` doesn't) — the runtime functions
// handle either, so composition tests accept whichever the composer emits.
bool ContainsKeyed(const std::string &haystack, const std::string &before, const std::string &after) {
    return Contains(haystack, before + "keyed" + after) || Contains(haystack, before + "anyKeyed" + after);
}

} // namespace

TEST_CASE("composition: structure for a single source stage") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    auto plan = BuildPhysicalPlan(con, "SELECT o_id, amount FROM orders WHERE amount > 20").unwrap();
    auto comp = BuildDandelionComposition(con, *plan, "Q", PlannerConfig{}).unwrap();

    CHECK(CountLeaves(*plan, DataSourceType::LOCAL_TABLE) == 1); // one base table (orders)
    CHECK(FindLeaf(*plan, "orders") != nullptr);
    CHECK(Contains(comp.dsl, "composition Q ("));
    // The template is broadcast to every invocation (`all`); a LOCAL_TABLE source
    // reads its host-provided blocks keyed by block index (`keyed`/`anyKeyed`).
    CHECK(ContainsKeyed(comp.dsl, "plume_stage (template = all st_0, inData = ", " tin_0)"));
    // Every stage's template set is a valid serialized pipeline template.
    auto templates = StageTemplates(comp);
    CHECK(templates.size() == plan->stages.size());
    for (auto &st : templates) {
        CHECK(plume::DeserializePipeline(*st).is_ok());
    }
}

TEST_CASE("composition: three-table join wiring") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    auto plan = BuildPhysicalPlan(con,
                                  "SELECT o.o_id, c.name, t.label FROM orders o "
                                  "JOIN customers c ON o.cust = c.c_id "
                                  "JOIN tiers t ON c.tier = t.t_id")
                    .unwrap();
    auto comp = BuildDandelionComposition(con, *plan, "J3", PlannerConfig{}).unwrap();

    CHECK(CountLeaves(*plan, DataSourceType::LOCAL_TABLE) == 3); // orders, customers, tiers
    CHECK(StageTemplates(comp).size() == plan->stages.size());
    CHECK(Contains(comp.dsl, "inData2 = all"));     // joins wired with a build side
    // Two join stages -> two `inData2` references.
    size_t joins = 0, pos = 0;
    while ((pos = comp.dsl.find("inData2 = all", pos)) != std::string::npos) {
        joins++;
        pos += 1;
    }
    CHECK(joins == 2);
}

TEST_CASE("composition: data parallelism emits keyed shardings") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    // max_splits>1 makes the co-partitioned join read both inputs keyed, and the
    // two-phase grouped aggregate read its shuffled partials keyed (`keyed`/`anyKeyed`).
    auto plan = BuildPhysicalPlan(con,
                                  "SELECT c.name, sum(o.amount) FROM orders o JOIN customers c "
                                  "ON o.cust = c.c_id GROUP BY c.name", Cfg(true, /*max_splits=*/4, /*target_rows_per_split=*/1))
                    .unwrap();
    auto comp = BuildDandelionComposition(con, *plan, "P", Cfg(true, /*max_splits=*/4,
                                                                          /*target_rows_per_split=*/1))
                    .unwrap();

    // The join's two inputs are both consumed keyed (co-partitioned on the join key).
    CHECK(ContainsKeyed(comp.dsl, "inData = ", ""));
    CHECK(ContainsKeyed(comp.dsl, "inData2 = ", ""));
    // The join strategy clause is part of the statement (before the `;`), never on a
    // dangling line of its own.
    CHECK(Contains(comp.dsl, ") by inData inner inData2;"));
    CHECK(!Contains(comp.dsl, ");\n by inData"));

    // At a single split every edge is a plain gather (`all`), no keyed sharding.
    auto serial_plan = BuildPhysicalPlan(con,
                                        "SELECT c.name, sum(o.amount) FROM orders o JOIN customers c "
                                        "ON o.cust = c.c_id GROUP BY c.name")
                          .unwrap();
    auto serial = BuildDandelionComposition(con, *serial_plan, "S", PlannerConfig{}).unwrap();
    CHECK(!ContainsKeyed(serial.dsl, "", " out_"));
}

TEST_CASE("composition: cross join gives the probe side keyed sharding, "
          "the build side all, and no by-clause") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    // `orders` (8 rows) is bigger than `tiers` (3 rows), so orders is expected to
    // end up as probe (keyed, split) and tiers as build (all, broadcast) — even
    // though composition.cpp only looks at each producer's own output_split, not
    // which relation is "orders" vs "tiers" by name.
    auto plan = BuildPhysicalPlan(con, "SELECT o.o_id, t.label FROM orders o CROSS JOIN tiers t",
                                  Cfg(true, /*max_splits=*/4, /*target_rows_per_split=*/1))
                    .unwrap();

    const Stage *join = nullptr;
    for (const auto &s : plan->stages) {
        if (s->LeadsWithJoin()) {
            join = s.get();
        }
    }
    CHECK(join != nullptr);
    if (join != nullptr) {
        const auto &probe_split = plan->stages[join->input_stages[0]]->pipeline.output_split;
        const auto &build_split = plan->stages[join->input_stages[1]]->pipeline.output_split;
        CHECK(probe_split.partitions > 1);        // the bigger side is split...
        CHECK(!probe_split.key_columns.empty());  // ...by (all of) its own real columns
        CHECK(build_split.partitions <= 1);       // the smaller side stays single-partition
    }

    auto comp = BuildDandelionComposition(con, *plan, "X",
                                                     Cfg(true, /*max_splits=*/4, /*target_rows_per_split=*/1))
                    .unwrap();
    CHECK(ContainsKeyed(comp.dsl, "inData = ", ""));  // probe: keyed
    CHECK(Contains(comp.dsl, "inData2 = all "));      // build: broadcast to every invocation
    // No pairing clause: a broadcast edge already reaches every invocation, there's
    // nothing to pair by key.
    CHECK(!Contains(comp.dsl, "by inData"));
}

namespace {

size_t CountOps(const PhysicalPlan &plan, exec::OpType type) {
    size_t n = 0;
    for (const auto &stage : plan.stages) {
        for (const auto &op : stage->pipeline.operators) {
            if (op->type == type) {
                n++;
            }
        }
    }
    return n;
}

// True if any join stage's *output* carries a column with the given name — i.e. a
// dead column that survives the join and would cross the next shuffle. (A join
// key legitimately crosses into the join itself as an input, so we only inspect
// join stages' outputs, not source stages.)
bool AnyJoinOutputCarries(const PhysicalPlan &plan, const std::string &col_name) {
    for (const auto &stage : plan.stages) {
        if (!stage->LeadsWithJoin()) {
            continue;
        }
        for (const auto &col : stage->output_schema.columns) {
            if (col.name == col_name) {
                return true;
            }
        }
    }
    return false;
}

} // namespace

TEST_CASE("structure: two-phase aggregation splits into partial + final") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    const char *sql = "SELECT region, sum(amount) FROM orders GROUP BY region";

    auto with = BuildPhysicalPlan(con, sql, Cfg(/*pre_aggregate=*/true)).unwrap();
    CHECK(CountOps(*with, exec::OpType::AGGREGATE) == 2); // partial (producing) + final

    auto without = BuildPhysicalPlan(con, sql, Cfg(/*pre_aggregate=*/false)).unwrap();
    CHECK(CountOps(*without, exec::OpType::AGGREGATE) == 1); // single post-shuffle aggregate
}

TEST_CASE("structure: DISTINCT aggregate parallelism is driven by input, not output, cardinality") {
    duckdb::DuckDB db(nullptr);
    duckdb::Connection con(db);
    // Few output groups (5), many input rows (2000) to dedup per group — a DISTINCT
    // aggregate's per-partition cost tracks the latter.
    con.Query("CREATE TABLE big(g INTEGER, v INTEGER)");
    con.Query("INSERT INTO big SELECT (i % 5), i FROM range(2000) t(i)");

    PlannerConfig cfg = Cfg(true, /*max_splits=*/100, /*target_rows_per_split=*/1);

    auto MaxPartitions = [](const PhysicalPlan &plan) {
        uint32_t n = 0;
        for (const auto &s : plan.stages) {
            n = std::max(n, s->pipeline.output_split.partitions);
        }
        return n;
    };

    // count(DISTINCT v): forced single-phase (DISTINCT has no algebraic combine). The
    // shuffle must size off the ~2000-row input estimate (capped at max_splits=100),
    // not the ~5-group output estimate.
    auto distinct_plan = BuildPhysicalPlan(con, "SELECT g, count(DISTINCT v) FROM big GROUP BY g", cfg).unwrap();
    CHECK(MaxPartitions(*distinct_plan) > 5);

    // first(v): also forced single-phase (not in the two-phase whitelist), but with no
    // DISTINCT involved the shuffle must still size off the (small) output-group
    // estimate, same as before this fix — not the 2000-row input.
    auto first_plan = BuildPhysicalPlan(con, "SELECT g, first(v) FROM big GROUP BY g", cfg).unwrap();
    CHECK(MaxPartitions(*first_plan) <= 10);
}

TEST_CASE("split: data-parallel execution matches DuckDB (mock runtime)") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    // max_splits=4 with target_rows_per_split=1 forces every parallelizable shuffle
    // to actually fan out (multiple invocations); the mock runtime must still produce
    // DuckDB's answer. Run each query at both 1 and 4 splits.
    for (uint32_t splits : {1u, 4u}) {
        // filter + projection (source partitions its output)
        ExpectMatch(con, "SELECT o_id, amount FROM orders WHERE amount > 20", false, {}, true, splits, 1);
        // grouped aggregate (two-phase, keyed by group)
        ExpectMatch(con, "SELECT region, sum(amount), count(*), min(amount), max(amount) FROM orders "
                         "GROUP BY region",
                    false, {}, true, splits, 1);
        // global aggregate (gathers to one invocation)
        ExpectMatch(con, "SELECT sum(amount), avg(amount), count(*) FROM orders", false, {}, true, splits, 1);
        // inner join (co-partitioned on the join key), then a grouped aggregate
        ExpectMatch(con, "SELECT c.name, sum(o.amount) FROM orders o JOIN customers c ON o.cust = c.c_id "
                         "GROUP BY c.name",
                    false, {}, true, splits, 1);
        // three-table join
        ExpectMatch(con, "SELECT o.o_id, c.name, t.label FROM orders o JOIN customers c ON o.cust = c.c_id "
                         "JOIN tiers t ON c.tier = t.t_id",
                    false, {}, true, splits, 1);
        // left outer join (unmatched left rows must appear exactly once)
        ExpectMatch(con, "SELECT c.name, o.o_id FROM customers c LEFT JOIN orders o ON o.cust = c.c_id",
                    false, {}, true, splits, 1);
        // order by + limit (top-n gathers to one invocation)
        ExpectMatch(con, "SELECT o_id, amount FROM orders ORDER BY amount DESC, o_id LIMIT 4", true, {},
                    true, splits, 1);
        // correlated subquery (DELIM join — its LHS is forced serial, join runs serially)
        ExpectMatch(con, "SELECT o_id, (SELECT max(amount) FROM orders o2 WHERE o2.cust = o.cust) "
                         "FROM orders o",
                    false, {}, true, splits, 1);
        // cross join (probe side split, build side broadcast to every invocation —
        // exercises MockRuntime::RunBlockStage's broadcast path at splits > 1)
        ExpectMatch(con, "SELECT o.o_id, t.label FROM orders o CROSS JOIN tiers t", false, {}, true, splits, 1);
        ExpectMatch(con, "SELECT o.o_id, t.label FROM tiers t CROSS JOIN orders o", false, {}, true, splits, 1);
        // uncorrelated scalar subquery comparison (Q22-shaped) — same broadcast
        // treatment, reached through BuildJoin's fallback instead of BuildCrossProduct
        ExpectMatch(con, "SELECT o_id, amount FROM orders WHERE amount > (SELECT avg(amount) FROM orders)", false,
                    {}, true, splits, 1);
    }
}

TEST_CASE("adaptive: multi-round execution matches DuckDB (mock runtime)") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    const std::vector<std::pair<std::string, bool>> queries = {
        {"SELECT o_id, amount FROM orders WHERE amount > 20", false},
        {"SELECT region, sum(amount), count(*), avg(amount), min(amount), max(amount) FROM orders GROUP BY region",
         false},
        {"SELECT sum(amount), avg(amount), count(*) FROM orders", false},
        {"SELECT c.name, sum(o.amount) FROM orders o JOIN customers c ON o.cust = c.c_id GROUP BY c.name", false},
        {"SELECT o.o_id, c.name, t.label FROM orders o JOIN customers c ON o.cust = c.c_id "
         "JOIN tiers t ON c.tier = t.t_id",
         false},
        {"SELECT c.name, o.o_id FROM customers c LEFT JOIN orders o ON o.cust = c.c_id", false},
        {"SELECT c.name, o.o_id FROM customers c FULL OUTER JOIN orders o ON o.cust = c.c_id", false},
        {"SELECT o_id, amount FROM orders ORDER BY amount DESC, o_id LIMIT 4", true},
        {"SELECT o_id, (SELECT max(amount) FROM orders o2 WHERE o2.cust = o.cust) FROM orders o", false},
        {"SELECT o.o_id, t.label FROM orders o CROSS JOIN tiers t", false},
        {"SELECT o_id, amount FROM orders WHERE amount > (SELECT avg(amount) FROM orders)", false},
        {"SELECT name FROM customers WHERE c_id NOT IN (SELECT cust FROM orders)", false},
        {"SELECT name FROM customers c WHERE EXISTS (SELECT 1 FROM orders o WHERE o.cust = c.c_id)", false},
        {"SELECT cust FROM orders UNION SELECT c_id FROM customers", false},
        {"SELECT cust, amount FROM orders UNION ALL SELECT c_id, tier FROM customers", false},
        {"SELECT DISTINCT region FROM orders", false},
        {"SELECT o_id, region, row_number() OVER (PARTITION BY region ORDER BY amount) FROM orders", false},
        {"WITH t AS (SELECT cust, sum(amount) AS s FROM orders GROUP BY cust) "
         "SELECT a.cust, b.s FROM t a JOIN t b ON a.cust = b.cust",
         false},
        {"SELECT region, sum(amount) FROM orders GROUP BY ROLLUP (region)", false},
    };
    for (uint32_t splits : {1u, 4u}) {
        for (bool pre_aggregate : {true, false}) {
            for (bool subtrees : {true, false}) {
                for (const auto &[sql, ordered] : queries) {
                    ExpectMatch(con, sql, ordered, {}, pre_aggregate, splits, 1, /*adaptive=*/true, subtrees);
                }
            }
        }
    }
}

// Queries with parts that don't depend on each other.
const std::vector<std::pair<std::string, bool>> kBranchingQueries = {
    // a union of joins
    {"SELECT c.name, o.amount FROM orders o JOIN customers c ON o.cust = c.c_id UNION ALL "
     "SELECT t.label, c.c_id FROM customers c JOIN tiers t ON c.tier = t.t_id",
     false},
    // a join of joins
    {"SELECT a.name, a.s, b.label, b.n FROM "
     "(SELECT c.name, c.tier, sum(o.amount) AS s FROM orders o JOIN customers c ON o.cust = c.c_id "
     " GROUP BY c.name, c.tier) a JOIN "
     "(SELECT t.t_id, t.label, count(*) AS n FROM customers c JOIN tiers t ON c.tier = t.t_id "
     " GROUP BY t.t_id, t.label) b ON a.tier = b.t_id ORDER BY a.name, b.label",
     true},
    // a CTE two joins read
    {"WITH j AS (SELECT c.name, c.tier, o.amount FROM orders o JOIN customers c ON o.cust = c.c_id) "
     "SELECT x.tier, x.label, x.n, y.m FROM (SELECT j.tier, t.label, count(*) AS n FROM j JOIN tiers t "
     " ON j.tier = t.t_id GROUP BY j.tier, t.label) x "
     "JOIN (SELECT tier, max(amount) AS m FROM j GROUP BY tier) y ON x.tier = y.tier",
     false},
    // a branch without any rows, under joins that keep or drop the other side's
    {"SELECT a.tier, a.n, b.label FROM (SELECT c.tier, count(*) AS n FROM orders o JOIN customers c "
     "ON o.cust = c.c_id GROUP BY c.tier) a JOIN (SELECT t.t_id, t.label FROM customers c JOIN tiers t "
     "ON c.tier = t.t_id GROUP BY t.t_id, t.label HAVING count(*) > 1000) b ON a.tier = b.t_id",
     false},
    {"SELECT a.tier, a.n, b.label FROM (SELECT c.tier, count(*) AS n FROM orders o JOIN customers c "
     "ON o.cust = c.c_id GROUP BY c.tier) a LEFT JOIN (SELECT t.t_id, t.label FROM customers c JOIN tiers t "
     "ON c.tier = t.t_id GROUP BY t.t_id, t.label HAVING count(*) > 1000) b ON a.tier = b.t_id",
     false},
};

TEST_CASE("adaptive: subtrees planned on their own match DuckDB (mock runtime)") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    for (const auto &[sql, ordered] : kBranchingQueries) {
        PlannerConfig cfg = Cfg(true, 4, 1);
        size_t cut = 0;
        RunAdaptive(con, sql, cfg, nullptr, &cut);
        CHECK_MSG(cut >= 2, sql);
        cfg.adaptive_subtrees = false;
        RunAdaptive(con, sql, cfg, nullptr, &cut);
        CHECK_MSG(cut == 0, sql);
        for (uint32_t splits : {1u, 4u}) {
            for (uint64_t rows_per_split : {1u, 3u}) {
                for (bool pre_aggregate : {true, false}) {
                    for (bool subtrees : {true, false}) {
                        ExpectMatch(con, sql, ordered, {}, pre_aggregate, splits, rows_per_split, /*adaptive=*/true,
                                    subtrees);
                    }
                }
            }
        }
    }
}

TEST_CASE("adaptive: later rounds read the materialized outputs of earlier ones") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    const std::string sql = "SELECT c.name, sum(o.amount) FROM orders o JOIN customers c ON o.cust = c.c_id "
                            "GROUP BY c.name ORDER BY c.name";
    PlannerConfig cfg = Cfg(true, 4, 1);
    cfg.adaptive = true;
    LogicalPlan plan = BuildLogicalPlan(con, sql, cfg).unwrap();
    MockRuntime runtime(con);

    // Round 1: the scans only, each output split for the join.
    auto first = PlanNext(plan, cfg).unwrap();
    CHECK(!plan.Done());
    CHECK(first->aqe_round == 0);
    CHECK(first->output_stages.size() == 2);
    for (const auto &s : first->stages) {
        CHECK(s->IsLeaf());
        CHECK(!s->LeadsWithJoin());
    }
    for (size_t s : first->output_stages) {
        CHECK(first->stages[s]->pipeline.output_split.partitions > 1);
    }
    runtime.RunRound(*first);
    for (size_t s : first->output_stages) {
        const RuntimeStats st = runtime.StatsOf(s);
        CHECK(st.rows > 0);
        CHECK(st.bytes > 0);
        plan.SetRuntimeStats(first->OutputName(s), st).unwrap();
    }
    // Only what is left remains: the scans are gone, their outputs are materialized leaves.
    size_t leaves = 0;
    for (NodeId n : plan.TopologicalOrder()) {
        CHECK(plan[n].kind != NodeKind::SCAN);
        if (plan[n].kind == NodeKind::MATERIALIZED) {
            CHECK(plan[n].AsMaterialized().stats.has_value());
            leaves++;
        }
    }
    CHECK(leaves == 2);

    // Round 2 reads both through materialized stages, without re-splitting them.
    auto second = PlanNext(plan, cfg).unwrap();
    CHECK(second->aqe_round == 1);
    size_t materialized = 0;
    for (const auto &s : second->stages) {
        if (s->IsMaterialized()) {
            materialized++;
        }
        if (s->LeadsWithJoin()) {
            CHECK(second->stages[s->input_stages[0]]->IsMaterialized());
            CHECK(second->stages[s->input_stages[1]]->IsMaterialized());
        }
    }
    CHECK(materialized == 2);
    CHECK(Contains(second->OutputName(second->output_stages[0]), "out_r1_"));

    // The rest runs to the end and matches DuckDB.
    uint32_t rounds = 0;
    auto rows = PlumeRows(RunAdaptive(con, sql, cfg, &rounds));
    CHECK(rounds > 2);
    CHECK(rows == DuckRows(con, sql));
}

namespace {

// The phases of the aggregates a round's stages run.
std::vector<exec::AggregatePhase> AggregatePhasesOf(const PhysicalPlan &plan) {
    std::vector<exec::AggregatePhase> phases;
    for (const auto &stage : plan.stages) {
        for (const auto &op : stage->pipeline.operators) {
            if (op->type == exec::OpType::AGGREGATE) {
                phases.push_back(static_cast<const exec::AggregateTemplate &>(*op).phase);
            }
        }
    }
    return phases;
}

// The phases of the aggregates left in a logical plan.
std::vector<exec::AggregatePhase> AggregatePhasesOf(const LogicalPlan &plan) {
    std::vector<exec::AggregatePhase> phases;
    for (NodeId n : plan.TopologicalOrder()) {
        if (plan[n].kind == NodeKind::AGGREGATE) {
            phases.push_back(plan[n].Op<exec::AggregateTemplate>().phase);
        }
    }
    return phases;
}

duckdb::Connection MakeBigDb(duckdb::DuckDB &db) {
    duckdb::Connection con(db);
    con.Query("CREATE TABLE big(g INTEGER, v INTEGER)");
    con.Query("INSERT INTO big SELECT (i % 5), i FROM range(2000) t(i)");
    return con;
}

}

TEST_CASE("adaptive: an aggregate a later round runs pre-aggregates in its input's round") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeBigDb(db);
    using P = exec::AggregatePhase;
    for (const std::string sql : {"SELECT g, sum(v), count(*), avg(v), min(v) FROM big WHERE v > 10 GROUP BY g",
                                  "SELECT sum(v), count(*), avg(v) FROM big WHERE v > 10"}) {
        PlannerConfig cfg = Cfg(true, 4, 1);
        cfg.adaptive = true;
        LogicalPlan plan = BuildLogicalPlan(con, sql, cfg).unwrap();
        MockRuntime runtime(con);

        // Round 1: scan, filter and the partial aggregate, in the leaf stages.
        auto first = PlanNext(plan, cfg).unwrap();
        CHECK(AggregatePhasesOf(*first) == std::vector<P>{P::PARTIAL});
        for (const auto &s : first->stages) {
            CHECK(s->IsLeaf());
        }
        runtime.RunRound(*first);
        CHECK(first->output_stages.size() == 1);
        const RuntimeStats st = runtime.StatsOf(first->output_stages[0]);
        CHECK(st.rows <= 5 * 4); // at most every group once per split, not ~2000 filtered rows
        plan.SetRuntimeStats(first->OutputName(first->output_stages[0]), st).unwrap();

        // Only the final aggregate is left, and it stays final through the planner's serialization.
        CHECK(AggregatePhasesOf(plan) == std::vector<P>{P::FINAL});
        auto bytes = SerializeToBuffer(plan);
        plan = DeserializeFromBytes<LogicalPlan>(bytes.data(), bytes.size());
        CHECK(AggregatePhasesOf(plan) == std::vector<P>{P::FINAL});

        // Round 2 combines the partial results without splitting the aggregate again.
        auto second = PlanNext(plan, cfg).unwrap();
        CHECK(AggregatePhasesOf(*second) == std::vector<P>{P::FINAL});

        auto rows = PlumeRows(RunAdaptive(con, sql, cfg));
        auto expected = DuckRows(con, sql);
        std::sort(rows.begin(), rows.end());
        std::sort(expected.begin(), expected.end());
        CHECK(rows == expected);
    }
}

TEST_CASE("adaptive: aggregates that can't be split or have no partial phase stay in their round") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeBigDb(db);
    auto first_round = [&](const std::string &sql, bool pre_aggregate) {
        PlannerConfig cfg = Cfg(pre_aggregate, 4, 1);
        cfg.adaptive = true;
        LogicalPlan plan = BuildLogicalPlan(con, sql, cfg).unwrap();
        return PlanNext(plan, cfg).unwrap();
    };
    // first() has no partial phase; nor does any aggregate with early aggregation off.
    CHECK(AggregatePhasesOf(*first_round("SELECT g, first(v) FROM big GROUP BY g", true)).empty());
    CHECK(AggregatePhasesOf(*first_round("SELECT g, sum(v) FROM big GROUP BY g", false)).empty());
    // An aggregate over a shared input: the input is stored once for all its readers.
    const char *shared = "WITH t AS (SELECT g, v FROM big WHERE v > 10) "
                         "SELECT * FROM (SELECT g, sum(v) FROM t GROUP BY g) a "
                         "JOIN (SELECT g, max(v) FROM t GROUP BY g) b ON a.g = b.g";
    auto plan = first_round(shared, true);
    CHECK(AggregatePhasesOf(*plan).empty());
    ExpectMatch(con, shared, false, {}, true, 4, 1, /*adaptive=*/true);
}

TEST_CASE("adaptive: an aggregate over a shared scan isn't pre-aggregated in the scan's round") {
    // both reads of remote_orders share one scan, so the stage projecting it for the
    // aggregate reads it gathered, serially. The aggregate stays in the next round's partitions.
    duckdb::DuckDB db(nullptr);
    auto con = MakeRemoteJoinDb(db, 1'000'000);
    const std::string sql = "SELECT o_id, cust FROM plume_remote('remote_orders') WHERE o_id IN "
                            "(SELECT max(o_id) FROM (SELECT o_id, cust FROM plume_remote('remote_orders')) t GROUP BY cust)";
    PlannerConfig cfg = Cfg(true, 4, 1);
    cfg.adaptive = true;
    cfg.optimize_remote_fetching = true; // share the two scans
    LogicalPlan plan = BuildLogicalPlan(con, sql, cfg).unwrap();
    auto first = PlanNext(plan, cfg).unwrap();
    CHECK(CountLeaves(*first, DataSourceType::REMOTE_PARQUET) == 1);
    CHECK(AggregatePhasesOf(*first).empty());
}

TEST_CASE("static: plans split aggregates in one round, as before") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeBigDb(db);
    using P = exec::AggregatePhase;
    auto plan = BuildPhysicalPlan(con, "SELECT g, sum(v) FROM big GROUP BY g", Cfg(true, 4, 1)).unwrap();
    auto phases = AggregatePhasesOf(*plan);
    std::sort(phases.begin(), phases.end());
    CHECK((phases == std::vector<P>{P::PARTIAL, P::FINAL}));
}

// The held sets a composition's planner call passes on (its second input list).
std::vector<std::string> PlannerHeldSets(const std::string &dsl) {
    const std::string call = "plume_planner (cfg = plcfg, plan_in = plan)(";
    const size_t start = dsl.find(call) + call.size();
    std::vector<std::string> sets;
    std::string list = dsl.substr(start, dsl.find(')', start) - start);
    for (size_t pos = 0; pos < list.size();) {
        const size_t comma = std::min(list.find(", ", pos), list.size());
        sets.push_back(list.substr(pos, comma - pos));
        pos = comma + 2;
    }
    return sets;
}

// The header's input names of a composition.
std::vector<std::string> HeaderInputs(const dandelion::DandelionComposition &comp) {
    return dandelion::ParseCompositionInputNames(comp).unwrap();
}

TEST_CASE("adaptive: plume_planner plans every later round from the serialized plan") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    const std::string sql = "SELECT c.name, sum(o.amount) FROM orders o JOIN customers c ON o.cust = c.c_id "
                            "GROUP BY c.name ORDER BY c.name";
    PlannerConfig cfg = Cfg(true, 4, 1);
    cfg.adaptive = true;
    LogicalPlan plan = BuildLogicalPlan(con, sql, cfg).unwrap();
    MockRuntime runtime(con);

    // The client: round 0, ending with the planner call over everything the rest reads.
    auto stages = PlanNext(plan, cfg).unwrap();
    plan.name = "q";
    auto comp = BuildFirstRoundComposition(con, *stages, plan, cfg).unwrap();
    CHECK(Contains(comp.dsl, "metafunction plume_planner (cfg, plan_in);"));
    CHECK(Contains(comp.dsl, "plume_planner (cfg = plcfg, plan_in = plan)("));
    CHECK(Contains(comp.dsl, ") => (result) {"));
    auto header = HeaderInputs(comp);
    CHECK(header.size() == comp.in_sets.size());
    CHECK(header[0] == "plcfg");
    CHECK(header[1] == "plan");
    const auto settings = comp.in_sets[0];
    runtime.RunRound(*stages);

    std::map<std::string, RuntimeStats> stats;
    auto record = [&](const PhysicalPlan &round) {
        for (size_t s : round.output_stages) {
            stats[round.OutputName(s)] = runtime.StatsOf(s);
        }
    };
    record(*stages);

    dandelion::DataItemVec plan_in = comp.in_sets[1];
    std::vector<std::string> held = PlannerHeldSets(comp.dsl);
    for (uint32_t round = 1;; round++) {
        CHECK(round < 16);
        // What the runtime hands the metafunction: settings, plan and the held sets' metadata.
        mock::Reset();
        mock::AddInput(0, mock::MakeBuffer(settings[0].data.data(), settings[0].data.size()), "cfg");
        mock::AddInput(1, mock::MakeBuffer(plan_in[0].data.data(), plan_in[0].data.size()), "plan");
        std::vector<abi::SetMetadata> metadata;
        for (const auto &name : held) {
            const RuntimeStats st = stats.count(name) ? stats[name] : RuntimeStats{};
            metadata.push_back({name, 1, st.bytes, st.rows});
        }
        mock::SetMetadataInputs(metadata);
        fn::RunPlanner().unwrap();
        const std::string dsl = mock::Plan();
        CHECK(Contains(dsl, "composition q_r" + std::to_string(round) + " ("));
        CHECK(Contains(dsl, ") => (result) {"));
        // The planner passes everything but the held sets as plan input sets, never as outputs.
        CHECK(mock::Outputs().empty());
        // Taken now: running the round below resets the mock ABI. Sets 0 and 1 hold the config and the
        // remaining plan when another planner call follows.
        std::vector<size_t> plan_input_sizes;
        for (const auto &set : mock::PlanInputs()) {
            plan_input_sizes.push_back(set.size());
        }
        std::string next_plan;
        if (mock::PlanInputs().size() >= 2) {
            for (const auto &o : mock::PlanInputs()[1]) {
                next_plan.assign(reinterpret_cast<const char *>(o.buffer.data()), o.buffer.size());
            }
        }

        // The same planning step, run here to execute the round on the mock runtime.
        plan = DeserializeFromBytes<LogicalPlan>(plan_in[0].data.data(), plan_in[0].data.size());
        for (const auto &name : held) {
            if (stats.count(name)) {
                plan.SetRuntimeStats(name, stats[name]).unwrap();
            }
        }
        stages = PlanNext(plan, cfg).unwrap();
        CHECK(stages->aqe_round == round);
        for (const auto &s : stages->stages) {
            if (s->IsMaterialized()) {
                const auto &set = static_cast<const MaterializedStage &>(*s).set_name;
                CHECK(std::find(held.begin(), held.end(), set) != held.end());
                CHECK(Contains(dsl, set));
            }
        }
        runtime.RunRound(*stages);
        record(*stages);
        if (plan.Done()) {
            CHECK(!Contains(dsl, "plume_planner (cfg"));
            CHECK(Contains(dsl, "result = outData"));
            CHECK(PlumeRows(Flatten(runtime.StageOutput(stages->root_idx))) == DuckRows(con, sql));
            break;
        }
        CHECK(plan_input_sizes.size() >= 2);
        if (plan_input_sizes.size() < 2) {
            return;
        }
        CHECK(plan_input_sizes[0] == 1);
        CHECK(plan_input_sizes[1] == 1);
        auto expected = SerializeToBuffer(plan);
        CHECK(next_plan == std::string(reinterpret_cast<const char *>(expected.data()), expected.size()));
        // The data inputs (the held sets, in application order) come first, then the plan inputs.
        std::string header = "composition q_r" + std::to_string(round) + " (";
        for (const auto &name : held) {
            header += name + ", ";
        }
        CHECK(Contains(dsl, header + "plcfg, plan, "));
        CHECK(Contains(dsl, "plume_planner (cfg = plcfg, plan_in = plan)("));
        plan_in = {dandelion::DataItem{0, "plan", dandelion::BinaryData(next_plan.begin(), next_plan.end())}};
        held = PlannerHeldSets(dsl);
    }
}

// A planner call of a composition.
struct PlannerCall {
    std::string plan_set;
    std::vector<std::string> held;
    std::string result;
};

std::vector<PlannerCall> PlannerCalls(const std::string &dsl) {
    const std::string start = "plume_planner (cfg = plcfg, plan_in = ";
    std::vector<PlannerCall> calls;
    for (size_t pos = dsl.find(start); pos != std::string::npos; pos = dsl.find(start, pos)) {
        pos += start.size();
        PlannerCall call;
        call.plan_set = dsl.substr(pos, dsl.find(')', pos) - pos);
        pos = dsl.find("(", pos) + 1;
        const std::string held = dsl.substr(pos, dsl.find(')', pos) - pos);
        for (size_t p = 0; p < held.size();) {
            const size_t comma = std::min(held.find(", ", p), held.size());
            call.held.push_back(held.substr(p, comma - p));
            p = comma + 2;
        }
        pos = dsl.find("=> (", pos) + 4;
        call.result = dsl.substr(pos, dsl.find(')', pos) - pos);
        calls.push_back(std::move(call));
    }
    return calls;
}

// Follows the planner calls of the composition `dsl` through plume_planner, running every round on the
// mock runtime. `inputs` holds the composition's own input sets (config and plans) by name. Returns
// the result of the last call.
BlockSet FollowPlannerCalls(MockRuntime &runtime, const std::string &dsl,
                            const std::map<std::string, dandelion::BinaryData> &inputs,
                            std::map<std::string, RuntimeStats> &stats, const std::string &result_set, size_t &calls) {
    BlockSet result;
    const auto &settings = inputs.at("plcfg");
    for (const PlannerCall &call : PlannerCalls(dsl)) {
        calls++;
        const auto &plan_bytes = inputs.at(call.plan_set);
        mock::Reset();
        mock::AddInput(0, mock::MakeBuffer(settings.data(), settings.size()), "cfg");
        mock::AddInput(1, mock::MakeBuffer(plan_bytes.data(), plan_bytes.size()), "plan");
        std::vector<abi::SetMetadata> metadata;
        for (const auto &name : call.held) {
            CHECK_MSG(stats.count(name), name); // written before: by this round or an earlier call
            metadata.push_back({name, 1, stats[name].bytes, stats[name].rows});
        }
        mock::SetMetadataInputs(metadata);
        fn::RunPlanner().unwrap();
        const std::string planned = mock::Plan();
        dandelion::DandelionComposition header;
        header.dsl = planned;
        const size_t name_start = planned.find("composition ") + 12;
        header.name = planned.substr(name_start, planned.find(' ', name_start) - name_start);
        const auto names = HeaderInputs(header);
        std::map<std::string, dandelion::BinaryData> next_inputs;
        for (size_t i = 0; i < mock::PlanInputs().size(); i++) {
            const std::string &name = names.at(call.held.size() + i);
            if (name == "plcfg" || name.rfind("plan", 0) == 0) {
                const auto &buf = mock::PlanInputs()[i].at(0).buffer;
                next_inputs[name] = dandelion::BinaryData(buf.data(), buf.data() + buf.size());
            }
        }

        // The same planning step, run here to execute the round.
        auto cfg = DeserializeFromBytes<PlannerConfig>(settings.data(), settings.size());
        auto plan = DeserializeFromBytes<LogicalPlan>(plan_bytes.data(), plan_bytes.size());
        for (const auto &name : call.held) {
            plan.SetRuntimeStats(name, stats.at(name)).unwrap();
        }
        auto stages = PlanNext(plan, cfg).unwrap();
        runtime.RunRound(*stages);
        for (size_t s : stages->output_stages) {
            stats[stages->OutputName(s)] = runtime.StatsOf(s);
        }
        const std::string set = call.result == "result" ? result_set : call.result;
        if (plan.Done()) {
            CHECK(PlannerCalls(planned).empty());
            result = Flatten(runtime.StageOutput(stages->root_idx));
            if (!set.empty()) {
                runtime.StoreOutput(stages->root_idx, set);
                stats[set] = runtime.StatsOf(stages->root_idx);
            }
        } else {
            result = FollowPlannerCalls(runtime, planned, next_inputs, stats, set, calls);
        }
    }
    return result;
}

TEST_CASE("adaptive: a composition's planner calls each plan a subtree") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    for (const auto &[sql, ordered] : kBranchingQueries) {
        PlannerConfig cfg = Cfg(true, 4, 1);
        cfg.adaptive = true;
        LogicalPlan plan = BuildLogicalPlan(con, sql, cfg).unwrap();
        plan.name = "q";
        auto stages = PlanNext(plan, cfg).unwrap();
        auto comp = BuildFirstRoundComposition(con, *stages, plan, cfg).unwrap();
        const auto calls = PlannerCalls(comp.dsl);
        CHECK_MSG(calls.size() >= 3, comp.dsl);
        CHECK(calls.back().result == "result");
        CHECK(calls.back().plan_set == "plan");

        std::map<std::string, dandelion::BinaryData> inputs;
        const auto header = HeaderInputs(comp);
        CHECK(header.size() == comp.in_sets.size());
        for (size_t i = 0; i < header.size(); i++) {
            if (header[i] == "plcfg" || header[i].rfind("plan", 0) == 0) {
                inputs[header[i]] = comp.in_sets[i].at(0).data;
            }
        }
        CHECK(inputs.size() == calls.size() + 1);

        MockRuntime runtime(con);
        runtime.RunRound(*stages);
        std::map<std::string, RuntimeStats> stats;
        for (size_t s : stages->output_stages) {
            stats[stages->OutputName(s)] = runtime.StatsOf(s);
        }
        size_t followed = 0;
        auto rows = PlumeRows(FollowPlannerCalls(runtime, comp.dsl, inputs, stats, "", followed));
        auto expected = DuckRows(con, sql);
        if (!ordered) {
            std::sort(rows.begin(), rows.end());
            std::sort(expected.begin(), expected.end());
        }
        CHECK_MSG(rows == expected, sql);
        CHECK(followed >= calls.size());
    }
}

TEST_CASE("adaptive: scans of later rounds read the sets the client prepared") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeRemoteJoinDb(db, 1'000'000);
    auto plan = BuildPhysicalPlan(con, "SELECT o.o_id, c.name FROM plume_remote('remote_orders') o "
                                       "JOIN customers c ON o.cust = c.cust", Cfg(true))
                    .unwrap();
    const LeafStage *orders = FindLeaf(*plan, "remote_orders");
    const LeafStage *customers = nullptr;
    for (const auto &s : plan->stages) {
        if (s->IsLeaf() && s.get() != orders) {
            customers = static_cast<const LeafStage *>(s.get());
        }
    }
    CHECK(orders && customers);
    if (!orders || !customers) {
        return;
    }

    // Without the client every leaf reads its prepared sets: parquet through pq_prepare.
    const std::string table = "tin_" + std::to_string(customers->scan->id);
    const std::string footers = "ftr_" + std::to_string(orders->scan->id);
    const std::string urls = "url_" + std::to_string(orders->scan->id);
    const std::vector<std::string> held = {table, footers, urls};
    auto comp = dandelion::WriteComposition("later", *plan, Cfg(true), nullptr, held).unwrap();
    CHECK(Contains(comp.dsl, "inData = keyed " + table + ")"));
    CHECK(Contains(comp.dsl, "footer = anyKeyed " + footers));
    CHECK(Contains(comp.dsl, "url = anyKeyed " + urls));
    const auto header = HeaderInputs(comp);
    CHECK(header.size() == comp.in_sets.size() + held.size());
    // The held sets are the composition's first inputs, `in_sets` follow them.
    CHECK(std::vector<std::string>(header.begin(), header.begin() + held.size()) == held);

    // The pq_prepare config is built from the descriptor.
    const std::string cfg_var = "cfg_" + std::to_string(orders->idx);
    const size_t pos = std::find(header.begin(), header.end(), cfg_var) - header.begin();
    CHECK(pos >= held.size());
    CHECK(pos < header.size());
    if (pos < held.size() || pos >= header.size()) {
        return;
    }
    const auto &item = comp.in_sets[pos - held.size()].at(0);
    auto cfg = DeserializeFromBytes<parquet::ParquetConfig>(item.data.data(), item.data.size());
    CHECK(cfg.file_row_group_offsets == std::vector<uint64_t>{0});
    CHECK(cfg.num_splits == orders->source_splits);

    // With the client, a composition ending with a planner call holds the sets its scans read.
    const std::string sql = "SELECT o.o_id, c.name FROM plume_remote('remote_orders') o "
                            "JOIN customers c ON o.cust = c.cust";
    LogicalPlan remaining = BuildLogicalPlan(con, sql, Cfg(true)).unwrap();
    remaining.name = "first";
    CatalogInputs client(con, Cfg(true));
    auto first = dandelion::WriteComposition(*plan, remaining, Cfg(true), {}, &client).unwrap();
    const auto first_header = HeaderInputs(first);
    const auto passed_on = PlannerHeldSets(first.dsl);
    for (NodeId n : remaining.TopologicalOrder()) {
        if (remaining[n].kind != NodeKind::SCAN) {
            continue;
        }
        const ScanSource &scan = remaining[n].AsScan();
        const std::string id = std::to_string(scan.id);
        const std::vector<std::string> sets = scan.source->type == SourceType::LOCAL_TABLE
                                                  ? std::vector<std::string>{"tin_" + id}
                                                  : std::vector<std::string>{"ftr_" + id, "url_" + id};
        for (const auto &set : sets) {
            CHECK(std::find(first_header.begin(), first_header.end(), set) != first_header.end());
            CHECK(std::find(passed_on.begin(), passed_on.end(), set) != passed_on.end());
        }
    }
    CHECK(first_header.size() == first.in_sets.size());
}

TEST_CASE("adaptive: max_planning_rounds caps the rounds, the last emits the rest") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    const std::string sql = "SELECT o.o_id, c.name, t.label FROM orders o JOIN customers c ON o.cust = c.c_id "
                            "JOIN tiers t ON c.tier = t.t_id ORDER BY o.o_id";
    for (uint32_t cap : {1u, 2u}) {
        PlannerConfig cfg = Cfg(true, 4, 1);
        cfg.max_planning_rounds = cap;
        uint32_t rounds = 0;
        auto rows = PlumeRows(RunAdaptive(con, sql, cfg, &rounds));
        CHECK(rounds == cap);
        CHECK(rows == DuckRows(con, sql));
    }
}

TEST_CASE("split: max_splits=1 leaves every stage unpartitioned") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    // The default cap of 1 must reproduce the previous (single-invocation) plan: no
    // producer carries a key or a partition count > 1, anywhere.
    auto plan = BuildPhysicalPlan(con,
                                  "SELECT region, sum(amount) FROM orders o JOIN customers c "
                                  "ON o.cust = c.c_id GROUP BY region ORDER BY region")
                    .unwrap();
    for (const auto &s : plan->stages) {
        CHECK(s->pipeline.output_split.partitions == 1);
        CHECK(s->pipeline.output_split.key_columns.empty());
    }
}

TEST_CASE("split: join inputs co-partition by their join keys") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    const uint32_t cap = 8;
    // target_rows_per_split=1 with the cap pushes parallelizable shuffles to the
    // cardinality estimate (>=1), bounded by the cap.
    auto plan = BuildPhysicalPlan(con,
                                  "SELECT o.o_id, c.name FROM orders o JOIN customers c ON o.cust = c.c_id", Cfg(true, cap, 1))
                    .unwrap();

    const Stage *join = nullptr;
    for (const auto &s : plan->stages) {
        if (s->LeadsWithJoin()) {
            join = s.get();
        }
    }
    CHECK(join != nullptr);
    if (join != nullptr) {
        const auto &lp = plan->stages[join->input_stages[0]]->pipeline.output_split;
        const auto &rp = plan->stages[join->input_stages[1]]->pipeline.output_split;
        // Both inputs partition by a (non-empty) key, into the SAME number of parts.
        CHECK(!lp.key_columns.empty());
        CHECK(!rp.key_columns.empty());
        CHECK(lp.partitions == rp.partitions);
        CHECK(lp.partitions > 1);          // both base tables estimate > 1 row
        CHECK(lp.partitions <= cap);       // capped by max_splits
    }
}

TEST_CASE("split: grouped aggregate keys by its group columns; sort gathers serially") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    const uint32_t cap = 8;

    // Two-phase grouped aggregate: the producing (partial) stage hash-partitions by
    // the leading group-key column [0].
    {
        auto plan = BuildPhysicalPlan(con, "SELECT region, sum(amount) FROM orders GROUP BY region", Cfg(/*pre_aggregate=*/true, cap, 1))
                        .unwrap();
        bool keyed = false;
        for (const auto &s : plan->stages) {
            const auto &sp = s->pipeline.output_split;
            if (!sp.key_columns.empty()) {
                keyed = true;
                CHECK(sp.key_columns == std::vector<uint32_t>{0});
                CHECK(sp.partitions >= 1);
                CHECK(sp.partitions <= cap);
            }
        }
        CHECK(keyed);
    }

    // Single-phase grouped aggregate (pre_aggregate off): the producer hash-partitions
    // by the group-key column [0] so equal groups meet in a single aggregate invocation.
    {
        auto plan = BuildPhysicalPlan(con, "SELECT region, sum(amount) FROM orders GROUP BY region", Cfg(/*pre_aggregate=*/false, cap, 1))
                        .unwrap();
        bool keyed = false;
        for (const auto &s : plan->stages) {
            const auto &sp = s->pipeline.output_split;
            if (!sp.key_columns.empty()) {
                keyed = true;
                CHECK(sp.key_columns == std::vector<uint32_t>{0});
                CHECK(sp.partitions >= 1);
                CHECK(sp.partitions <= cap);
            }
        }
        CHECK(keyed);
    }

    // A global sort gathers every row into one invocation: its producer is serial.
    {
        auto plan =
            BuildPhysicalPlan(con, "SELECT o_id FROM orders ORDER BY o_id", Cfg(true, cap, 1))
                .unwrap();
        for (const auto &s : plan->stages) {
            CHECK(s->pipeline.output_split.partitions == 1);
            CHECK(s->pipeline.output_split.key_columns.empty());
        }
    }
}

TEST_CASE("structure: dead join-key columns are pruned before the aggregate shuffle") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    // count(*) reads no column and `cust`/`c_id` (the join keys) are dead after the
    // join. With pre-aggregate on, the partial aggregate consumes them inside the join
    // stage, so they never cross the shuffle. (Pre-aggregate off carries the dead join
    // output across the shuffle until the input-pruning pass lands — see the TODO in
    // BuildAggregate.)
    const char *sql = "SELECT c.name, count(*) FROM orders o JOIN customers c "
                      "ON o.cust = c.c_id GROUP BY c.name";
    auto plan = BuildPhysicalPlan(con, sql, Cfg(/*pre_aggregate=*/true)).unwrap();
    CHECK(!AnyJoinOutputCarries(*plan, "cust"));
    CHECK(!AnyJoinOutputCarries(*plan, "c_id"));
}

// NOTE: file-source (CSV/parquet, local or remote) tests used to live here. They
// depended on the SQL FROM/JOIN source-detection + rewrite pass that lived in the
// now-deleted client/src/compiler.cpp (scan FROM/JOIN tokens, classify local file
// vs. remote URL, rewrite to plume_remote(...) / load as LOCAL_TABLE). That pass
// was never ported to the new client.cpp when the client was rebuilt around the
// Client class — see PROGRESS.md / ask the person who ran this refactor. Once it's
// restored, these tests (CSV/parquet LOCAL_TABLE and REMOTE_CSV/REMOTE_PARQUET
// sources, bracket-lists, comma-FROM local files, sources nested in a subquery,
// pushdown on/off equivalence) should come back.

TEST_CASE("e2e: uncorrelated scalar subquery comparison (Q22-shaped)") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    ExpectMatch(con, "SELECT o_id, amount FROM orders WHERE amount > (SELECT avg(amount) FROM orders)", false);
}

TEST_CASE("composition: uncorrelated scalar subquery comparison gives the "
          "bigger side keyed sharding, the subquery side all") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    auto plan = BuildPhysicalPlan(con, "SELECT o_id, amount FROM orders WHERE amount > (SELECT avg(amount) FROM orders)", Cfg(true, /*max_splits=*/8, /*target_rows_per_split=*/1))
                    .unwrap();

    const Stage *join = nullptr;
    for (const auto &s : plan->stages) {
        if (s->LeadsWithJoin()) {
            join = s.get();
        }
    }
    CHECK(join != nullptr);
    if (join != nullptr) {
        auto jt = std::static_pointer_cast<exec::JoinTemplate>(join->pipeline.operators[0]);
        CHECK(jt->kind == exec::JoinKind::INNER);

        const auto &probe_split = plan->stages[join->input_stages[0]]->pipeline.output_split;
        const auto &build_split = plan->stages[join->input_stages[1]]->pipeline.output_split;
        CHECK(probe_split.partitions > 1);        // orders (the bigger side) is split...
        CHECK(!probe_split.key_columns.empty());  // ...by its own real columns, not the dummy join key
        CHECK(build_split.partitions <= 1);       // the one-row avg subquery stays single-partition
    }

    auto comp = BuildDandelionComposition(con, *plan, "Y",
                                                     Cfg(true, /*max_splits=*/8, /*target_rows_per_split=*/1))
                    .unwrap();
    CHECK(ContainsKeyed(comp.dsl, "inData = ", ""));
    CHECK(Contains(comp.dsl, "inData2 = all "));
    CHECK(!Contains(comp.dsl, "by inData"));
}

TEST_CASE("e2e: correlated scalar subquery (DELIM join)") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    // Each order whose amount equals the maximum amount among its customer's orders.
    const char *sql = "SELECT o_id, cust, amount FROM orders o "
                      "WHERE amount = (SELECT max(amount) FROM orders o2 WHERE o2.cust = o.cust)";
    ExpectMatch(con, sql, /*ordered=*/false, {}, /*pre_aggregate=*/true);
    ExpectMatch(con, sql, /*ordered=*/false, {}, /*pre_aggregate=*/false);
}

// A correlated subquery whose outer row may have no matching inner rows, so the
// LEFT (single) delim join must keep it (subquery -> NULL, predicate false).
TEST_CASE("e2e: correlated subquery over a join (DELIM join)") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    const char *sql =
        "SELECT o.o_id, o.amount FROM orders o JOIN customers c ON o.cust = c.c_id "
        "WHERE o.amount > (SELECT avg(amount) FROM orders o2 WHERE o2.cust = o.cust)";
    ExpectMatch(con, sql, /*ordered=*/false, {}, /*pre_aggregate=*/true);
    ExpectMatch(con, sql, /*ordered=*/false, {}, /*pre_aggregate=*/false);
}

// An OR predicate spanning both join sides (TPC-H Q7/Q19-shaped). DuckDB v2
// attaches it to the join as an expression condition over `left ++ right`,
// which Plume evaluates as a residual next to the equi key.
TEST_CASE("e2e: join with an OR condition spanning both sides") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    for (const char *sql :
         {"SELECT o_id, c_id FROM orders o JOIN customers c ON o.cust = c.c_id "
          "WHERE (o.region = 'east' AND c.tier = 1) OR (o.region = 'west' AND c.tier = 2)",
          "SELECT o_id, name FROM customers c JOIN orders o ON o.cust = c.c_id "
          "WHERE (c.name = 'carol' AND o.amount > 50) OR (c.tier = 2 AND o.region = 'west')",
          // expression join keys: Plume appends computed key columns to both sides
          "SELECT o_id, c_id FROM orders o JOIN customers c ON CAST(o.cust AS BIGINT) = CAST(c.c_id AS BIGINT) "
          "WHERE (o.region = 'east' AND c.tier = 1) OR (o.region = 'west' AND c.tier = 2)"}) {
        ExpectMatch(con, sql, /*ordered=*/false);
    }
}

// The non-inner join kinds, each matched against DuckDB. The query syntax maps to
// the join types DuckDB's planner/optimizer emits: FULL OUTER -> OUTER, EXISTS ->
// RIGHT_SEMI, NOT EXISTS -> RIGHT_ANTI, IN -> SEMI, NOT IN -> MARK + filter. (A
// RIGHT JOIN is flipped to LEFT by the optimizer.)
TEST_CASE("e2e: outer joins (LEFT / RIGHT / FULL OUTER)") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    for (const char *sql :
         {"SELECT o.o_id, c.name FROM orders o LEFT JOIN customers c ON o.cust = c.c_id",
          "SELECT o.o_id, c.name FROM orders o RIGHT JOIN customers c ON o.cust = c.c_id",
          "SELECT o.o_id, c.name FROM orders o FULL OUTER JOIN customers c ON o.cust = c.c_id"}) {
        ExpectMatch(con, sql, /*ordered=*/false);
    }
}

TEST_CASE("e2e: semi/anti joins (EXISTS / NOT EXISTS / IN / NOT IN)") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    for (const char *sql :
         {"SELECT o_id FROM orders o WHERE EXISTS (SELECT 1 FROM customers c WHERE c.c_id = o.cust)",
          "SELECT o_id FROM orders o WHERE NOT EXISTS (SELECT 1 FROM customers c WHERE c.c_id = o.cust)",
          "SELECT o_id FROM orders o WHERE cust IN (SELECT c_id FROM customers)",
          "SELECT o_id FROM orders o WHERE cust NOT IN (SELECT c_id FROM customers)"}) {
        ExpectMatch(con, sql, /*ordered=*/false);
    }
}

// NOT IN where the subquery yields a NULL: the MARK join's marker must be NULL
// (not false) for non-matching probe rows, so SQL's three-valued NOT IN returns
// no rows. Validates the null-aware marker against DuckDB.
TEST_CASE("e2e: NOT IN with a NULL in the subquery (null-aware mark join)") {
    duckdb::DuckDB db(nullptr);
    duckdb::Connection con(db);
    con.Query("CREATE TABLE t(x INTEGER)");
    con.Query("INSERT INTO t VALUES (1),(2),(3),(8)");
    con.Query("CREATE TABLE s(y INTEGER)");
    con.Query("INSERT INTO s VALUES (2),(NULL)");
    ExpectMatch(con, "SELECT x FROM t WHERE x NOT IN (SELECT y FROM s)", /*ordered=*/false);
    ExpectMatch(con, "SELECT x FROM t WHERE x IN (SELECT y FROM s)", /*ordered=*/false);
}

// A correlated subquery the deliminator keeps as a real DELIM join (the
// correlated column is used as a join key inside the subquery): exercises
// BuildDelimJoin + the duplicate-eliminated DISTINCT + DELIM_GET.
TEST_CASE("e2e: correlated subquery kept as a DELIM join") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    const char *sql = "SELECT o.o_id FROM orders o "
                      "WHERE o.amount = (SELECT max(amount) FROM orders o2, customers c2 "
                      "WHERE o2.cust = c2.c_id AND c2.c_id = o.cust)";
    ExpectMatch(con, sql, /*ordered=*/false, {}, /*pre_aggregate=*/true);
    ExpectMatch(con, sql, /*ordered=*/false, {}, /*pre_aggregate=*/false);
}

// A TPC-H Q2-shaped query: the outer query and the correlated subquery share a
// common sub-plan, so DuckDB materializes it as a CTE and keeps a DELIM join over
// it. Exercises the full path: materialized CTE + CTE_SCAN fan-out + DELIM_JOIN +
// DELIM_GET, matched against DuckDB.
TEST_CASE("e2e: Q2-shaped correlated subquery (CTE + DELIM join)") {
    duckdb::DuckDB db(nullptr);
    duckdb::Connection con(db);
    con.Query("CREATE TABLE part(p_id INTEGER, sz INTEGER)");
    con.Query("INSERT INTO part VALUES (1,15),(2,15),(3,20),(4,15)");
    con.Query("CREATE TABLE ps(p_id INTEGER, s_id INTEGER, cost INTEGER)");
    con.Query("INSERT INTO ps VALUES (1,10,100),(1,11,80),(2,10,50),(2,12,55),(3,10,30),(4,11,200),(4,12,150)");
    con.Query("CREATE TABLE supp(s_id INTEGER, nat INTEGER)");
    con.Query("INSERT INTO supp VALUES (10,1),(11,1),(12,2)");
    const char *sql = "SELECT p.p_id, ps.cost FROM part p, ps, supp "
                      "WHERE p.p_id = ps.p_id AND ps.s_id = supp.s_id AND p.sz = 15 "
                      "AND ps.cost = (SELECT min(ps2.cost) FROM ps ps2, supp supp2 "
                      "WHERE p.p_id = ps2.p_id AND ps2.s_id = supp2.s_id)";
    ExpectMatch(con, sql, /*ordered=*/false, {}, /*pre_aggregate=*/true);
    ExpectMatch(con, sql, /*ordered=*/false, {}, /*pre_aggregate=*/false);
}

// A correlated-subquery plan reuses a stage's output as the input of more than
// one downstream stage (the CTE feeds the outer probe and the delim DISTINCT).
// Confirm the decomposer produces that fan-out and the dandelion composition
// still builds valid, deserializable stage templates over it.
TEST_CASE("composition: CTE/DELIM plan wires stage-output fan-out") {
    duckdb::DuckDB db(nullptr);
    duckdb::Connection con(db);
    con.Query("CREATE TABLE part(p_id INTEGER, sz INTEGER)");
    con.Query("INSERT INTO part VALUES (1,15),(2,15),(3,20),(4,15)");
    con.Query("CREATE TABLE ps(p_id INTEGER, s_id INTEGER, cost INTEGER)");
    con.Query("INSERT INTO ps VALUES (1,10,100),(1,11,80),(2,10,50),(2,12,55),(3,10,30),(4,11,200),(4,12,150)");
    con.Query("CREATE TABLE supp(s_id INTEGER, nat INTEGER)");
    con.Query("INSERT INTO supp VALUES (10,1),(11,1),(12,2)");
    const char *sql = "SELECT p.p_id, ps.cost FROM part p, ps, supp "
                      "WHERE p.p_id = ps.p_id AND ps.s_id = supp.s_id AND p.sz = 15 "
                      "AND ps.cost = (SELECT min(ps2.cost) FROM ps ps2, supp supp2 "
                      "WHERE p.p_id = ps2.p_id AND ps2.s_id = supp2.s_id)";
    auto plan = BuildPhysicalPlan(con, sql).unwrap();

    // Some stage's output is consumed by 2+ downstream stages (fan-out).
    std::map<size_t, int> consumers;
    for (const auto &stage : plan->stages) {
        for (size_t in : stage->input_stages) {
            consumers[in]++;
        }
    }
    bool fan_out = false;
    for (auto &[id, n] : consumers) {
        fan_out = fan_out || n >= 2;
    }
    CHECK(fan_out);

    auto comp = BuildDandelionComposition(con, *plan, "Q2", PlannerConfig{}).unwrap();
    auto templates = StageTemplates(comp);
    CHECK(templates.size() == plan->stages.size());
    for (auto &st : templates) {
        CHECK(plume::DeserializePipeline(*st).is_ok());
    }
}

// A TPC-H Q15-shaped query: two textually identical (non-correlated) grouped-
// aggregate subqueries get de-duplicated by DuckDB into one materialized CTE,
// referenced once directly (feeding a JOIN, which needs a real hash-shuffle of
// the CTE's output) and once through a plain projection down to a single column
// (feeding a scalar MAX subquery, which needs no shuffle at all). Regression
// test for a bug where the projection-only reference got fused onto whichever
// stage the JOIN's shuffle produced, silently collapsing that stage's schema
// and leaving the JOIN's shuffle key pointing past the end of the row.
TEST_CASE("e2e: Q15-shaped shared aggregate (CTE feeds join + scalar subquery)") {
    duckdb::DuckDB db(nullptr);
    duckdb::Connection con(db);
    con.Query("CREATE TABLE supp(supp INTEGER, name VARCHAR)");
    con.Query("INSERT INTO supp VALUES (1,'a'),(2,'b'),(3,'c')");
    con.Query("CREATE TABLE lit(supp INTEGER, amt INTEGER)");
    con.Query("INSERT INTO lit VALUES (1,10),(1,15),(2,40),(2,5),(3,1)");
    const char *sql =
        "SELECT s.supp, s.name, rev.total FROM supp s, "
        "(SELECT supp AS c2, sum(amt) AS total FROM lit GROUP BY c2) rev "
        "WHERE s.supp = rev.c2 AND rev.total = (SELECT max(total) FROM "
        "(SELECT supp AS c2, sum(amt) AS total FROM lit GROUP BY c2) rev2) "
        "ORDER BY s.supp";
    ExpectMatch(con, sql, /*ordered=*/true, {}, /*pre_aggregate=*/true, /*max_splits=*/4);
    ExpectMatch(con, sql, /*ordered=*/true, {}, /*pre_aggregate=*/false, /*max_splits=*/4);
}

// --- dynamic filter (join build -> remote parquet probe scan pruning) ------------------

TEST_CASE("dynamic filter: attaches to an INNER join's build side, marks the remote probe leaf") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeRemoteJoinDb(db, /*orders_cardinality=*/1'000'000);
    auto plan = BuildPhysicalPlan(con, "SELECT o.o_id, c.name FROM plume_remote('remote_orders') o "
                                       "JOIN customers c ON o.cust = c.cust", Cfg(true))
                    .unwrap();

    const LeafStage *orders = FindLeaf(*plan, "remote_orders");
    const auto &in = OnlyDynFilter(orders);
    CHECK(in.file_column == 1); // "cust" is file column 1 of (o_id, cust)
    CHECK(orders->scan->projection);
    CHECK(int32_t(in.scan_column) == parquet::ScanColumnIndex(*orders->scan->projection, int32_t(in.file_column)));
    CHECK(in.source_stage < plan->stages.size());
    CHECK_MSG(!in.prune, "no footer statistics -> nothing to prune, probe only");
    // pq_stage learns the probe column from the scan's pipeline.
    CHECK(orders->pipeline.dynamic_filter_probes.size() == 1);
    CHECK(orders->pipeline.dynamic_filter_probes[0] == (exec::DynamicFilterProbeSpec{in.filter_id, in.scan_column}));

    const Stage &build_stage = *plan->stages[in.source_stage];
    const auto *dyn = FindDynamicFilterBuild(build_stage, in.filter_id);
    CHECK(dyn != nullptr);
    CHECK(dyn->column == 0); // "cust" is column 0 of customers(cust, name)

    // The producer -> consumer link is the reverse of the consumer -> producer one.
    CHECK(build_stage.ProducesDynFilter());
    CHECK(build_stage.dynamic_filter_outputs == std::vector<uint32_t>{in.filter_id});
}

// Regression test: the dynamic filter's build side above is a plain local table, so the
// producing stage is a LOCAL_TABLE *leaf* stage, not a COMMON/JOIN one -- the common
// case, not an edge case (a join's build side isn't restricted to any particular
// stage type). BuildDandelionComposition must still bind that stage's dynFilter
// output: every leaf-stage branch used to skip the ProducesDynFilter() check (only the
// non-leaf branch did it), so plume_pq_prepare's `dynFilter = all dfltr_N` referenced a
// variable nothing in the composition body ever produced.
TEST_CASE("dynamic filter: producing leaf stage's dynFilter output is actually bound in the dsl") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeRemoteJoinDb(db, /*orders_cardinality=*/1'000'000);
    auto plan = BuildPhysicalPlan(con, "SELECT o.o_id, c.name FROM plume_remote('remote_orders') o "
                                       "JOIN customers c ON o.cust = c.cust", Cfg(true))
                    .unwrap();

    const LeafStage *orders = FindLeaf(*plan, "remote_orders");
    const Stage &build_stage = *plan->stages[OnlyDynFilter(orders).source_stage];
    CHECK(build_stage.ProducesDynFilter());
    CHECK(build_stage.IsLeaf()); // the case this regression test targets

    auto comp = BuildDandelionComposition(con, *plan, "DF", Cfg(true)).unwrap();

    const std::string dyn_var = "dfltr_" + std::to_string(build_stage.idx);
    // pq_stage consumes it by name (no row-group statistics -> no pq_prepare)...
    CHECK(Contains(comp.dsl, "inBuffers = keyed data_" + std::to_string(orders->idx) + ", dynFilter = all " + dyn_var));
    CHECK(!Contains(comp.dsl, "plume_pq_prepare ("));
    // ...and the producing stage's own function application must actually bind it as an
    // output, or the reference above is dangling.
    CHECK(Contains(comp.dsl, dyn_var + " = dynFilter"));
    // The function it's declared on must expose the output at all.
    CHECK(Contains(comp.dsl, "=> (outData, dynFilter"));
    // A local-table leaf runs as one instance -> its single filter item needs no combination.
    CHECK(!Contains(comp.dsl, "plume_df_combine"));
}

TEST_CASE("dynamic filter: probe column sorted in the files -> pq_prepare prunes before the fetch") {
    duckdb::DuckDB db(nullptr);
    // "cust" row groups [0,99], [100,199], ... -> each spans 1/4 of the range.
    auto con = MakeRemoteJoinDb(db, 1'000'000, {{0, 99}, {100, 199}, {200, 299}, {300, 399}});
    auto plan = BuildPhysicalPlan(con, "SELECT o.o_id, c.name FROM plume_remote('remote_orders') o "
                                       "JOIN customers c ON o.cust = c.cust", Cfg(true))
                    .unwrap();
    const LeafStage *orders = FindLeaf(*plan, "remote_orders");
    CHECK(OnlyDynFilter(orders).prune);

    auto comp = BuildDandelionComposition(con, *plan, "DF", Cfg(true)).unwrap();
    const std::string dyn_var = "dfltr_" + std::to_string(OnlyDynFilter(orders).source_stage);
    CHECK(Contains(comp.dsl, "url = anyKeyed url_" + std::to_string(orders->idx) + ", dynFilter = all " + dyn_var));
    // pq_stage evaluates the pruning filter on the rows too (regions no longer carry it).
    CHECK(Contains(comp.dsl, "inBuffers = keyed data_" + std::to_string(orders->idx) + ", dynFilter = all " + dyn_var));

    // Unclustered: every row group spans the whole range -> probe only.
    duckdb::DuckDB db2(nullptr);
    auto con2 = MakeRemoteJoinDb(db2, 1'000'000, {{0, 399}, {1, 398}, {0, 397}, {2, 399}});
    auto plan2 = BuildPhysicalPlan(con2, "SELECT o.o_id, c.name FROM plume_remote('remote_orders') o "
                                         "JOIN customers c ON o.cust = c.cust", Cfg(true))
                     .unwrap();
    const LeafStage *orders2 = FindLeaf(*plan2, "remote_orders");
    CHECK(!OnlyDynFilter(orders2).prune);
}

namespace {

// A remote build side whose key "cust" is unique over `card` rows.
struct FakeRemoteCustomers : RemoteParquetDataSource {
    explicit FakeRemoteCustomers(uint64_t card) {
        name = "remote_customers";
        schema = Schema{{{"cust", {TypeId::INT32}, false}, {"name", {TypeId::VARCHAR}, false}}};
        cardinality_total = card;
        paths = {"fake://remote_customers.parquet"};
        footer_bytes = {{0}};
        metadata.push_back({});
    }
    Result<void> Resolve(const RemoteResolver &) override { return Ok(); }
};

} // namespace

TEST_CASE("dynamic filter: attached by the share of build keys the build side keeps") {
    // Unfiltered build side: it keeps every key -> every probe row has a partner, no filter.
    {
        duckdb::DuckDB db(nullptr);
        auto con = MakeRemoteJoinDb(db, 1'000'000, {}, std::make_shared<FakeRemoteCustomers>(10'000));
        auto plan = BuildPhysicalPlan(con, "SELECT o.o_id, c.name FROM plume_remote('remote_orders') o "
                                           "JOIN plume_remote('remote_customers') c ON o.cust = c.cust", Cfg(true))
                        .unwrap();
        CHECK(!HasDynFilter(FindLeaf(*plan, "remote_orders")));
    }
    // A filter on a non-key build column keeps only part of the keys -> filter.
    {
        duckdb::DuckDB db(nullptr);
        auto con = MakeRemoteJoinDb(db, 1'000'000, {}, std::make_shared<FakeRemoteCustomers>(10'000));
        auto plan = BuildPhysicalPlan(con, "SELECT o.o_id, c.name FROM plume_remote('remote_orders') o "
                                           "JOIN plume_remote('remote_customers') c ON o.cust = c.cust "
                                           "WHERE c.name = 'alice'", Cfg(true))
                        .unwrap();
        CHECK(HasDynFilter(FindLeaf(*plan, "remote_orders")));
    }
}

namespace {

std::unique_ptr<PhysicalPlan> RemoteJoinPlan(const std::string &sql) {
    duckdb::DuckDB db(nullptr);
    auto con = MakeRemoteJoinDb(db, 1'000'000);
    return BuildPhysicalPlan(con, sql, Cfg(true)).unwrap();
}

size_t CountDynamicFilterBuilds(const PhysicalPlan &plan) {
    size_t n = 0;
    for (auto &s : plan.stages) {
        n += DynamicFilterBuilds(*s).size();
    }
    return n;
}

} // namespace

TEST_CASE("dynamic filter: SEMI and RIGHT_SEMI joins filter their probe side") {
    // orders IN (customers): customers is the build side of a SEMI join.
    auto semi = RemoteJoinPlan("SELECT o.o_id FROM plume_remote('remote_orders') o "
                               "WHERE o.cust IN (SELECT cust FROM customers)");
    CHECK(semi->ToString().find("SEMI") != std::string::npos);
    CHECK(OnlyDynFilter(FindLeaf(*semi, "remote_orders")).file_column == 1);

    // customers IN (orders): DuckDB builds on the small side, i.e. a RIGHT_SEMI probing orders.
    auto right_semi = RemoteJoinPlan("SELECT c.name FROM customers c "
                                     "WHERE c.cust IN (SELECT cust FROM plume_remote('remote_orders'))");
    CHECK(right_semi->ToString().find("RIGHT_SEMI") != std::string::npos);
    CHECK(HasDynFilter(FindLeaf(*right_semi, "remote_orders")));
}

TEST_CASE("dynamic filter: multi-key joins and residuals filter on every equality key") {
    auto plan = RemoteJoinPlan("SELECT o.o_id, c.name FROM plume_remote('remote_orders') o "
                               "JOIN customers c ON o.cust = c.cust AND o.o_id = c.cust + 1 AND o.o_id > c.cust");
    const LeafStage *orders = FindLeaf(*plan, "remote_orders");
    // One filter per key: cust = c.cust and o_id = c.cust + 1 (a computed build key column).
    CHECK(orders->dynamic_filter_inputs.size() == 2);
    std::set<uint32_t> file_cols, filters, sources;
    for (const auto &in : orders->dynamic_filter_inputs) {
        file_cols.insert(in.file_column);
        filters.insert(in.filter_id);
        sources.insert(in.source_stage);
    }
    CHECK((file_cols == std::set<uint32_t>{0, 1}));
    CHECK(filters.size() == 2);     // different build columns: separate taps...
    CHECK(sources.size() == 1);     // ...of the same build stage
    CHECK(CountDynamicFilterBuilds(*plan) == 2);
    CHECK(orders->pipeline.dynamic_filter_probes.size() == 2);

    // IS NOT DISTINCT FROM matches NULL keys, which the filter rejects.
    auto null_eq = RemoteJoinPlan("SELECT o.o_id, c.name FROM plume_remote('remote_orders') o "
                                  "JOIN customers c ON o.cust IS NOT DISTINCT FROM c.cust");
    CHECK(!HasDynFilter(FindLeaf(*null_eq, "remote_orders")));
    CHECK(CountDynamicFilterBuilds(*null_eq) == 0);
}

TEST_CASE("dynamic filter: traced through group keys and other joins") {
    auto agg = RemoteJoinPlan("SELECT o.cust, o.n, c.name FROM "
                              "(SELECT cust, count(*) AS n FROM plume_remote('remote_orders') GROUP BY cust) o "
                              "JOIN customers c ON o.cust = c.cust");
    CHECK(OnlyDynFilter(FindLeaf(*agg, "remote_orders")).file_column == 1);

    // An aggregate's result can't be traced.
    auto agg_value = RemoteJoinPlan("SELECT o.cust, c.name FROM "
                                    "(SELECT cust, max(o_id) AS m FROM plume_remote('remote_orders') GROUP BY cust) o "
                                    "JOIN customers c ON o.m = c.cust");
    CHECK(!HasDynFilter(FindLeaf(*agg_value, "remote_orders")));

    // o_id passes through the LEFT join with tiers to the INNER join with customers.
    auto joined = RemoteJoinPlan("SELECT o.o_id, t.name, c.name FROM plume_remote('remote_orders') o "
                                 "LEFT JOIN (SELECT cust AS tier, name FROM customers) t ON o.cust = t.tier "
                                 "JOIN customers c ON o.o_id = c.cust");
    CHECK(OnlyDynFilter(FindLeaf(*joined, "remote_orders")).file_column == 0);

    // LIMIT keeps the first rows of its input, so filtering that input isn't equivalent.
    auto limited = RemoteJoinPlan("SELECT o.o_id, c.name FROM "
                                  "(SELECT * FROM plume_remote('remote_orders') LIMIT 100) o "
                                  "JOIN customers c ON o.cust = c.cust");
    CHECK(!HasDynFilter(FindLeaf(*limited, "remote_orders")));
}

TEST_CASE("dynamic filter: star schema -> several builds filter one scan, bound into one dynFilter input") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeRemoteJoinDb(db, 1'000'000);
    con.Query("CREATE TABLE items(item INTEGER, label VARCHAR)");
    con.Query("INSERT INTO items VALUES (1, 'x'), (3, 'y')");
    auto plan = BuildPhysicalPlan(con, "SELECT o.o_id, c.name, i.label FROM plume_remote('remote_orders') o "
                                       "JOIN customers c ON o.cust = c.cust "
                                       "JOIN items i ON o.o_id = i.item", Cfg(true))
                    .unwrap();

    const LeafStage *orders = FindLeaf(*plan, "remote_orders");
    CHECK(orders->dynamic_filter_inputs.size() == 2);
    const auto sources = orders->DynFilterSourceStages();
    CHECK(sources.size() == 2);
    std::set<uint32_t> file_cols;
    for (const auto &in : orders->dynamic_filter_inputs) {
        file_cols.insert(in.file_column);
        CHECK(FindDynamicFilterBuild(*plan->stages[in.source_stage], in.filter_id) != nullptr);
    }
    CHECK((file_cols == std::set<uint32_t>{0, 1}));

    auto comp = BuildDandelionComposition(con, *plan, "DF", Cfg(true)).unwrap();
    const std::string binding = "dynFilter = all {dfltr_" + std::to_string(sources[0]) + ", dfltr_" +
                                std::to_string(sources[1]) + "}";
    CHECK(Contains(comp.dsl, "inBuffers = keyed data_" + std::to_string(orders->idx) + ", " + binding));
    for (uint32_t src : sources) {
        CHECK(Contains(comp.dsl, "dfltr_" + std::to_string(src) + " = dynFilter"));
    }

    // The plan printer shows the taps and both ends of every filter edge.
    const std::string text = plan->ToString();
    CHECK(Contains(text, "DYNAMIC_FILTER_BUILD"));
    for (const auto &in : orders->dynamic_filter_inputs) {
        const std::string f = "dynfilter #" + std::to_string(in.filter_id);
        CHECK(Contains(text, f + ": " + orders->pipeline.input_schema.columns[in.scan_column].name +
                                 " (file column " + std::to_string(in.file_column) + ") <- Stage #" +
                                 std::to_string(in.source_stage) + "  (probe)"));
        CHECK(Contains(text, f + " -> Stage #" + std::to_string(orders->idx)));
    }
}

TEST_CASE("dynamic filter: prune mode is decided per filter") {
    duckdb::DuckDB db(nullptr);
    // "cust" sorted in the files (prunes), "o_id" without statistics (probe only).
    auto con = MakeRemoteJoinDb(db, 1'000'000, {{0, 99}, {100, 199}, {200, 299}, {300, 399}});
    con.Query("CREATE TABLE items(item INTEGER, label VARCHAR)");
    con.Query("INSERT INTO items VALUES (1, 'x'), (3, 'y')");
    auto plan = BuildPhysicalPlan(con, "SELECT o.o_id, c.name, i.label FROM plume_remote('remote_orders') o "
                                       "JOIN customers c ON o.cust = c.cust "
                                       "JOIN items i ON o.o_id = i.item", Cfg(true))
                    .unwrap();
    const LeafStage *orders = FindLeaf(*plan, "remote_orders");
    CHECK(orders->dynamic_filter_inputs.size() == 2);
    const DynamicFilterInput *cust = nullptr, *o_id = nullptr;
    for (const auto &in : orders->dynamic_filter_inputs) {
        (in.file_column == 1 ? cust : o_id) = &in;
    }
    CHECK(cust && o_id);
    CHECK(cust->prune);
    CHECK(!o_id->prune);
    CHECK(orders->PrunesByDynFilter());

    auto comp = BuildDandelionComposition(con, *plan, "DF", Cfg(true)).unwrap();
    // pq_prepare waits only for the pruning filter's producer, pq_stage for both.
    CHECK(Contains(comp.dsl, "url = anyKeyed url_" + std::to_string(orders->idx) + ", dynFilter = all dfltr_" +
                                 std::to_string(cust->source_stage) + ")"));
    CHECK(Contains(comp.dsl, "inBuffers = keyed data_" + std::to_string(orders->idx) + ", dynFilter = all {"));
}

namespace {

// A real parquet source of 10 row groups x 2048 rows: o_id 0..20479, "cust" = o_id / 100 (sorted ->
// each row group spans 1/10 of its range, prune mode), "k" = o_id * 7919 mod 20480 (scattered ->
// every row group spans the whole range, probe mode). Registered as plume_remote('pq_orders') next
// to the local tables customers(cust, name) and items(item, label).
struct DynFilterParquetDb {
    std::string path;
    duckdb::DuckDB db{nullptr};
    duckdb::Connection con{db};
    std::shared_ptr<SourceCatalog> catalog = std::make_shared<SourceCatalog>();

    DynFilterParquetDb() {
        namespace fs = std::filesystem;
        const fs::path dir = fs::temp_directory_path() / "plume_test_dyn_filter";
        fs::create_directories(dir);
        path = (dir / "orders.parquet").string();
        CHECK(!con.Query("COPY (SELECT range::INTEGER AS o_id, (range // 100)::INTEGER AS cust, "
                         "((range * 7919) % 20480)::INTEGER AS k FROM range(20480)) TO '" + path +
                         "' (FORMAT PARQUET, ROW_GROUP_SIZE 2048)")->HasError());
        con.Query("CREATE TABLE customers(cust INTEGER, name VARCHAR)");
        con.Query("INSERT INTO customers VALUES (5, 'alice'), (100, 'bob'), (199, 'carol'), (100000, 'nobody')");
        con.Query("CREATE TABLE items(item INTEGER, label VARCHAR)");
        con.Query("INSERT INTO items VALUES (511, 'x'), (11000, 'y'), (12345, 'z'), (20000, 'w'), (7, 'v')");

        auto src = CreateRemoteParquetSource("pq_orders", {"file://" + path});
        RemoteResolver resolver(AutoFetcher(), 2);
        CHECK(src->Resolve(resolver).is_ok());
        CHECK(resolver.Execute().is_ok());
        CHECK(static_cast<RemoteParquetDataSource &>(*src).metadata.at(0).row_groups.size() == 10);
        CHECK(catalog->Add(src).is_ok());
        auto registry = duckdb::make_shared_ptr<PlumeRemoteInfo>();
        registry->catalog = catalog;
        RegisterPlumeRemote(con, std::move(registry));
    }

    // Runs `sql` (over plume_remote('pq_orders')) through the mock runtime and checks the result
    // against DuckDB running it over read_parquet. Returns the plan and the runtime for inspection.
    std::pair<std::unique_ptr<PhysicalPlan>, std::unique_ptr<MockRuntime>> ExpectMatch(
            const std::string &sql, const PlannerConfig &cfg = Cfg(true)) {
        auto plan = BuildPhysicalPlan(con, sql, cfg).unwrap();
        auto runtime = std::make_unique<MockRuntime>(con);
        auto plume_rows = PlumeRows(runtime->Run(*plan));
        std::string duck_sql = sql;
        const std::string from = "plume_remote('pq_orders')";
        const std::string to = "read_parquet('" + path + "')";
        for (size_t pos = duck_sql.find(from); pos != std::string::npos; pos = duck_sql.find(from, pos + to.size())) {
            duck_sql.replace(pos, from.size(), to);
        }
        auto duck_rows = DuckRows(con, duck_sql);
        std::sort(plume_rows.begin(), plume_rows.end());
        std::sort(duck_rows.begin(), duck_rows.end());
        CHECK_MSG(plume_rows == duck_rows, "result mismatch for: " + sql + " (plume " +
                                               std::to_string(plume_rows.size()) + " rows, duckdb " +
                                               std::to_string(duck_rows.size()) + " rows)");
        return {std::move(plan), std::move(runtime)};
    }
};

uint64_t RowCount(const PartitionedBlocks &parts) {
    uint64_t n = 0;
    for (auto &[p, blocks] : parts) {
        for (auto &b : blocks) {
            Schema schema;
            auto chunks = memory::ImportBlockChunks(const_cast<uint8_t *>(b.data()), b.size(), schema).unwrap();
            for (auto &c : chunks) {
                n += c->size();
            }
        }
    }
    return n;
}

} // namespace

TEST_CASE("dynamic filter e2e: a pruning filter is forwarded through pq_prepare and pq_stage") {
    DynFilterParquetDb t;
    auto [plan, runtime] = t.ExpectMatch("SELECT o.o_id, o.cust, c.name FROM plume_remote('pq_orders') o "
                                         "JOIN customers c ON o.cust = c.cust");
    const LeafStage *orders = FindLeaf(*plan, "pq_orders");
    const auto &in = OnlyDynFilter(orders);
    CHECK(in.prune);
    // The producer emitted its filter, and the scan only produced the rows of matching keys:
    // cust 5, 100, 199 -> 300 rows of 20480.
    CHECK(runtime->DynamicFilterOutputs(in.source_stage).size() == 1);
    CHECK(runtime->DynamicFilterOutputs(in.source_stage)[0].identifier == exec::DynamicFilterIdent(in.filter_id));
    CHECK(RowCount(runtime->StageOutput(orders->idx)) == 300);
}

TEST_CASE("dynamic filter e2e: pruning and probe-only filters of two builds on one scan") {
    DynFilterParquetDb t;
    auto [plan, runtime] = t.ExpectMatch("SELECT o.o_id, c.name, i.label FROM plume_remote('pq_orders') o "
                                         "JOIN customers c ON o.cust = c.cust "
                                         "JOIN items i ON o.k = i.item");
    const LeafStage *orders = FindLeaf(*plan, "pq_orders");
    CHECK(orders->dynamic_filter_inputs.size() == 2);
    CHECK(orders->DynFilterSourceStages().size() == 2);
    bool has_prune = false, has_probe = false;
    for (const auto &in : orders->dynamic_filter_inputs) {
        (in.prune ? has_prune : has_probe) = true;
    }
    CHECK(has_prune && has_probe);
    // Both filters applied: at most the rows whose cust and k both match (the exact sets have no
    // false positives).
    auto expected = DuckRows(t.con, "SELECT count(*) FROM read_parquet('" + t.path + "') "
                                    "WHERE cust IN (5, 100, 199) AND k IN (511, 11000, 12345, 20000, 7)");
    CHECK(std::to_string(RowCount(runtime->StageOutput(orders->idx))) == expected.at(0));

    // Probe-only filter alone.
    auto [plan2, runtime2] = t.ExpectMatch("SELECT o.o_id, i.label FROM plume_remote('pq_orders') o "
                                           "JOIN items i ON o.k = i.item");
    const LeafStage *orders2 = FindLeaf(*plan2, "pq_orders");
    CHECK(!OnlyDynFilter(orders2).prune);
    CHECK(RowCount(runtime2->StageOutput(orders2->idx)) == 5);

    // An empty build side: the scan produces nothing at all.
    auto [plan3, runtime3] = t.ExpectMatch("SELECT o.o_id, c.name FROM plume_remote('pq_orders') o "
                                           "JOIN customers c ON o.cust = c.cust WHERE c.name = 'nobody'");
    const LeafStage *orders3 = FindLeaf(*plan3, "pq_orders");
    CHECK(orders3 && orders3->ConsumesDynFilter());
    CHECK(RowCount(runtime3->StageOutput(orders3->idx)) == 0);
}

TEST_CASE("dynamic filter e2e: transitive keys filter a scan that never meets the build directly") {
    DynFilterParquetDb t;
    // a.cust = c.cust and b.cust = a.cust: customers' keys bound b.cust too, so its scan is filtered
    // by the same tap although b only ever joins (a JOIN customers). With a RIGHT join b's
    // unmatched rows are dropped as well; a SEMI join drops a's unmatched rows like an INNER one.
    const std::string b = "(SELECT cust, k FROM plume_remote('pq_orders')) b ON b.cust = a.cust";
    for (const std::string &sql : {
             "SELECT a.o_id, b.k, c.name FROM plume_remote('pq_orders') a JOIN customers c ON a.cust = c.cust JOIN " + b,
             "SELECT a.o_id, b.k, c.name FROM plume_remote('pq_orders') a JOIN customers c ON a.cust = c.cust "
             "LEFT JOIN " + b,
             "SELECT a.o_id, b.k FROM plume_remote('pq_orders') a JOIN " + b +
                 " WHERE a.cust IN (SELECT cust FROM customers)"}) {
        auto [plan, runtime] = t.ExpectMatch(sql);
        std::vector<const LeafStage *> scans;
        for (auto &s : plan->stages) {
            if (s->IsLeaf() && static_cast<const LeafStage &>(*s).scan->data_source->name == "pq_orders") {
                scans.push_back(static_cast<const LeafStage *>(s.get()));
            }
        }
        CHECK_MSG(scans.size() == 2, sql);
        std::set<uint32_t> sources;
        for (const LeafStage *scan : scans) {
            const auto &in = OnlyDynFilter(scan);
            CHECK(in.file_column == 1);
            sources.insert(in.source_stage);
            // cust 5, 100, 199 -> 300 rows of 20480 per scan.
            CHECK_MSG(RowCount(runtime->StageOutput(scan->idx)) == 300, sql);
        }
        // Both from the one tap on customers.
        CHECK(sources.size() == 1);
        CHECK(DynamicFilterBuilds(*plan->stages[*sources.begin()]).size() == 1);
    }
}

TEST_CASE("dynamic filter e2e: a filtered scan passes the filter on through another key") {
    DynFilterParquetDb t;
    // customers filters a (on cust); a's surviving rows then filter b on a different key (a.k =
    // b.o_id): the predicate on customers reaches b, which shares no key with it.
    const std::string sql = "SELECT a.o_id, b.cust, c.name FROM plume_remote('pq_orders') a "
                            "JOIN customers c ON a.cust = c.cust "
                            "JOIN (SELECT o_id, cust FROM plume_remote('pq_orders')) b ON b.o_id = a.k";
    auto [plan, runtime] = t.ExpectMatch(sql);
    const LeafStage *a = nullptr, *b = nullptr;
    for (auto &s : plan->stages) {
        if (s->IsLeaf() && static_cast<const LeafStage &>(*s).scan->data_source->name == "pq_orders") {
            auto *leaf = static_cast<const LeafStage *>(s.get());
            (OnlyDynFilter(leaf).file_column == 1 ? a : b) = leaf;
        }
    }
    CHECK(a && b);
    CHECK(OnlyDynFilter(b).file_column == 0); // o_id
    // cust 5, 100, 199 -> 300 rows of a, whose 300 distinct k values select 300 rows of b.
    CHECK(RowCount(runtime->StageOutput(a->idx)) == 300);
    CHECK(RowCount(runtime->StageOutput(b->idx)) == 300);
    // a's own scan builds b's filter from the rows its probe keeps.
    CHECK(OnlyDynFilter(b).source_stage == a->idx);
}

TEST_CASE("dynamic filter e2e: a parallel producer's filter items are combined before the scan") {
    DynFilterParquetDb t;
    // The grouped aggregate over customers runs once per shuffle partition and taps its keys, so
    // each instance emits a filter item: plume_df_combine merges them into one per filter id.
    const std::string sql = "SELECT o.o_id, c.n FROM plume_remote('pq_orders') o "
                            "JOIN (SELECT cust, count(*) AS n FROM customers GROUP BY cust) c ON o.cust = c.cust";
    const auto cfg = Cfg(true, /*max_splits=*/4, /*target_rows_per_split=*/1);
    auto [plan, runtime] = t.ExpectMatch(sql, cfg);
    const LeafStage *orders = FindLeaf(*plan, "pq_orders");
    const auto &in = OnlyDynFilter(orders);
    const Stage &producer = *plan->stages[in.source_stage];
    CHECK(!producer.IsLeaf());
    CHECK(plan->stages[producer.input_stages.at(0)]->pipeline.output_split.partitions > 1);

    // The scan gets the single combined item; cust 5, 100, 199 -> 300 rows of 20480.
    CHECK(runtime->DynamicFilterOutputs(in.source_stage).size() == 1);
    CHECK(runtime->DynamicFilterOutputs(in.source_stage)[0].identifier == exec::DynamicFilterIdent(in.filter_id));
    CHECK(RowCount(runtime->StageOutput(orders->idx)) == 300);

    auto comp = BuildDandelionComposition(t.con, *plan, "DF", cfg).unwrap();
    const std::string src = std::to_string(in.source_stage);
    CHECK(Contains(comp.dsl, "function plume_df_combine (dynFilter) => (combDynFilter"));
    CHECK(Contains(comp.dsl, "dfltr_" + src + " = dynFilter"));
    CHECK(Contains(comp.dsl, "plume_df_combine (dynFilter = all dfltr_" + src + ") => (dfltrc_" + src +
                                 " = combDynFilter);"));
    // Every consumer binds the combined items: only the combiner reads the raw ones.
    CHECK(Contains(comp.dsl, "inBuffers = keyed data_" + std::to_string(orders->idx) + ", dynFilter = all dfltrc_" + src));
    size_t raw_reads = 0;
    const std::string raw = "all dfltr_" + src;
    for (size_t pos = comp.dsl.find(raw); pos != std::string::npos; pos = comp.dsl.find(raw, pos + 1)) {
        raw_reads++;
    }
    CHECK(raw_reads == 1);
}

TEST_CASE("dynamic filter: dropped when the probe scan is shared with another consumer") {
    // The materialized CTE's scan also feeds the count, which needs the rows the filter would drop.
    auto plan = RemoteJoinPlan("WITH o AS MATERIALIZED (SELECT * FROM plume_remote('remote_orders')) "
                               "SELECT o.o_id, c.name, x.n FROM o JOIN customers c ON o.cust = c.cust, "
                               "(SELECT count(*) AS n FROM o) x");
    CHECK(CountLeaves(*plan, DataSourceType::REMOTE_PARQUET) == 1);
    CHECK(!HasDynFilter(FindLeaf(*plan, "remote_orders")));
    CHECK(CountDynamicFilterBuilds(*plan) == 0);
}

TEST_CASE("dynamic filter: disabled via PlannerConfig -> leaf isn't marked") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeRemoteJoinDb(db, /*orders_cardinality=*/1'000'000);
    PlannerConfig cfg;
    cfg.dynamic_filter = false;
    auto plan = BuildPhysicalPlan(con,
                                  "SELECT o.o_id, c.name FROM plume_remote('remote_orders') o "
                                  "JOIN customers c ON o.cust = c.cust", cfg)
                    .unwrap();

    const LeafStage *orders = FindLeaf(*plan, "remote_orders");
    CHECK(!HasDynFilter(orders));
    CHECK(orders->pipeline.dynamic_filter_probes.empty());
    CHECK(CountDynamicFilterBuilds(*plan) == 0);
}

TEST_CASE("dynamic filter: build side too large relative to the probe -> not attached") {
    duckdb::DuckDB db(nullptr);
    // The probe (remote_orders) is only 10 rows; customers' 2 rows are not <= 10 * 0.2 = 2...
    // make it unambiguous by using a threshold no real cardinality clears.
    auto con = MakeRemoteJoinDb(db, /*orders_cardinality=*/10);
    PlannerConfig cfg;
    cfg.dynamic_filter_selectivity_threshold = 0.0; // nothing clears this but an empty build side
    auto plan = BuildPhysicalPlan(con,
                                  "SELECT o.o_id, c.name FROM plume_remote('remote_orders') o "
                                  "JOIN customers c ON o.cust = c.cust", cfg)
                    .unwrap();

    const LeafStage *orders = FindLeaf(*plan, "remote_orders");
    CHECK(!HasDynFilter(orders));
}

TEST_CASE("dynamic filter: not attached for a join that keeps unmatched probe rows") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeRemoteJoinDb(db, /*orders_cardinality=*/1'000'000);
    auto plan = BuildPhysicalPlan(con, "SELECT o.o_id, c.name FROM plume_remote('remote_orders') o "
                                       "LEFT JOIN customers c ON o.cust = c.cust", Cfg(true))
                    .unwrap();

    const LeafStage *orders = FindLeaf(*plan, "remote_orders");
    CHECK(!HasDynFilter(orders));
}

TEST_CASE("dynamic filter: not attached when the probe side isn't a remote parquet leaf") {
    // Both sides local tables -> the probe side never traces to a REMOTE_PARQUET leaf.
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    auto plan = BuildPhysicalPlan(con, "SELECT o.o_id, c.name FROM orders o JOIN customers c "
                                       "ON o.cust = c.c_id", Cfg(true))
                    .unwrap();
    CHECK(CountDynamicFilterBuilds(*plan) == 0);
}

TEST_CASE("e2e: filters DuckDB proves empty by statistics") {
    // amount <= 200 in every row: DuckDB replaces these subtrees with an EMPTY_RESULT.
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    ExpectMatch(con, "SELECT o_id, amount FROM orders WHERE amount > 1000", false);
    ExpectMatch(con, "SELECT region, count(*) FROM orders WHERE amount > 1000 GROUP BY region", false);
    ExpectMatch(con, "SELECT count(*), sum(amount) FROM orders WHERE amount > 1000", false);
    ExpectMatch(con, "SELECT o.o_id, c.name FROM orders o JOIN customers c ON o.cust = c.c_id "
                     "WHERE o.amount > 1000", false);
}

TEST_CASE("plume_remote: column statistics reach DuckDB's optimizer") {
    duckdb::DuckDB db(nullptr);
    duckdb::Connection con(db);
    auto orders = std::make_shared<FakeRemoteOrders>(1'000'000);
    orders->col_stats.resize(2);
    orders->col_stats[1].has_min = orders->col_stats[1].has_max = true;
    orders->col_stats[1].min_value = duckdb::Value::INTEGER(1);
    orders->col_stats[1].max_value = duckdb::Value::INTEGER(50);
    auto catalog_ptr = std::make_shared<SourceCatalog>();
    CHECK(catalog_ptr->Add(orders).is_ok());
    auto registry = duckdb::make_shared_ptr<PlumeRemoteInfo>();
    registry->catalog = catalog_ptr;
    RegisterPlumeRemote(con, std::move(registry));

    // cust > 100 can't hold for cust in [1, 50]: the remote scan is optimized away.
    auto empty = BuildPhysicalPlan(con, "SELECT o_id FROM plume_remote('remote_orders') WHERE cust > 100").unwrap();
    CHECK(CountLeaves(*empty, DataSourceType::REMOTE_PARQUET) == 0);
    auto kept = BuildPhysicalPlan(con, "SELECT o_id FROM plume_remote('remote_orders') WHERE cust > 10").unwrap();
    CHECK(CountLeaves(*kept, DataSourceType::REMOTE_PARQUET) == 1);
}

TEST_CASE("RemoteParquetDataSource: column min/max bound every file") {
    namespace fs = std::filesystem;
    const fs::path dir = fs::temp_directory_path() / "plume_test_remote_stats";
    fs::create_directories(dir);
    const std::string a = (dir / "a.parquet").string();
    const std::string b = (dir / "b.parquet").string();
    {
        duckdb::DuckDB db(nullptr);
        duckdb::Connection con(db);
        CHECK(!con.Query("COPY (SELECT range AS k FROM range(100, 300)) TO '" + a + "' (FORMAT PARQUET)")->HasError());
        CHECK(!con.Query("COPY (SELECT range AS k FROM range(0, 100)) TO '" + b + "' (FORMAT PARQUET)")->HasError());
    }

    auto src = CreateRemoteParquetSource("stats", {"file://" + a, "file://" + b});
    RemoteResolver resolver(AutoFetcher(), 2);
    CHECK(src->Resolve(resolver).is_ok());
    CHECK(resolver.Execute().is_ok());
    CHECK(src->col_stats.size() == 1);
    const auto &k = src->col_stats[0];
    CHECK(k.has_min && k.min_value == duckdb::Value::BIGINT(0));
    CHECK(k.has_max && k.max_value == duckdb::Value::BIGINT(299));
    CHECK(k.not_null);
    fs::remove_all(dir);
}

TEST_CASE("ResolveAndRewriteSources: a source referenced twice is resolved once") {
    namespace fs = std::filesystem;
    const fs::path dir = fs::temp_directory_path() / "plume_test_resolve_twice";
    fs::create_directories(dir);
    const std::string a = (dir / "a.parquet").string();
    {
        duckdb::DuckDB db(nullptr);
        duckdb::Connection con(db);
        CHECK(!con.Query("COPY (SELECT range AS k FROM range(0, 300)) TO '" + a + "' (FORMAT PARQUET)")->HasError());
    }

    // A self join: both references share one catalog entry, whose files must be queued once.
    SourceCatalog catalog;
    RemoteResolver resolver(AutoFetcher(), 4);
    const std::string url = "file://" + a;
    auto sql = ResolveAndRewriteSources("SELECT * FROM plume_remote(" + url + ") x JOIN plume_remote(" + url +
                                            ") y ON x.k = y.k",
                                        catalog, resolver);
    CHECK(sql.is_ok());
    CHECK(catalog.size() == 1);
    auto src = catalog.Get(0).unwrap();
    CHECK(src->cardinality_total == 300);
    CHECK(src->cardinalities == std::vector<uint64_t>{300});
    fs::remove_all(dir);
}

// --- collapsed early aggregates (PlanBuilder::CollapseEarlyAggregates) --------------------

namespace {

// `l` has keys 1..20 (two rows each), `r` keys 1..5 and 30: most of `l` is unmatched, so a
// grouping by `r.k` after an outer join has a NULL group whose rows come from every partition.
duckdb::Connection MakeOuterJoinDb(duckdb::DuckDB &db) {
    duckdb::Connection con(db);
    con.Query("CREATE TABLE l(k INTEGER, v INTEGER)");
    con.Query("INSERT INTO l SELECT i % 20 + 1, i FROM range(40) t(i)");
    con.Query("CREATE TABLE r(k INTEGER, w INTEGER)");
    con.Query("INSERT INTO r VALUES (1, 10), (2, 20), (3, 30), (4, 40), (5, 50), (30, 300)");
    return con;
}

void ExpectMatchAllModes(duckdb::Connection &con, const std::string &sql) {
    for (bool pre_aggregate : {true, false}) {
        for (uint32_t splits : {1u, 4u}) {
            ExpectMatch(con, sql, /*ordered=*/false, {}, pre_aggregate, splits, /*target_rows_per_split=*/1);
        }
    }
}

} // namespace

TEST_CASE("structure: an aggregate over a keyed join on its group key is fused into the join stage") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    const char *sql = "SELECT c_id, count(*), sum(amount) FROM orders JOIN customers ON cust = c_id GROUP BY c_id";
    auto plan = BuildPhysicalPlan(con, sql, Cfg(true, /*max_splits=*/4, /*target_rows_per_split=*/1)).unwrap();

    CHECK(CountOps(*plan, exec::OpType::AGGREGATE) == 1); // no partial + combine
    size_t join_stages = 0;
    for (const auto &s : plan->stages) {
        if (!s->LeadsWithJoin()) {
            continue;
        }
        join_stages++;
        bool has_agg = false;
        for (const auto &op : s->pipeline.operators) {
            has_agg |= op->type == exec::OpType::AGGREGATE;
        }
        CHECK(has_agg);
    }
    CHECK(join_stages == 1);
}

TEST_CASE("e2e: aggregates over keyed joins on their group keys (pre-aggregate on and off)") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    for (const char *sql : {
             "SELECT c_id, count(*), sum(amount), avg(amount) FROM orders JOIN customers ON cust = c_id GROUP BY c_id",
             "SELECT cust, name, min(amount), max(amount) FROM orders JOIN customers ON cust = c_id GROUP BY cust, name",
             "SELECT region, count(*) FROM orders JOIN customers ON cust = c_id GROUP BY region",
         }) {
        ExpectMatchAllModes(con, sql);
    }
}

TEST_CASE("e2e: aggregates over outer joins group the NULL-extended keys correctly") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeOuterJoinDb(db);
    for (const char *sql : {
             // grouped by the NULL-extended side: one NULL group across partitions
             "SELECT r.k, count(*), sum(v) FROM l LEFT JOIN r ON l.k = r.k GROUP BY r.k",
             "SELECT r.k, count(*), sum(v) FROM r RIGHT JOIN l ON l.k = r.k GROUP BY r.k",
             "SELECT l.k, count(*), sum(w) FROM l RIGHT JOIN r ON l.k = r.k GROUP BY l.k",
             "SELECT l.k, r.k, count(*) FROM l FULL OUTER JOIN r ON l.k = r.k GROUP BY l.k, r.k",
             "SELECT r.k, count(*) FROM l FULL OUTER JOIN r ON l.k = r.k GROUP BY r.k",
             // grouped by the preserved side
             "SELECT l.k, count(*), sum(w) FROM l LEFT JOIN r ON l.k = r.k GROUP BY l.k",
             "SELECT r.k, count(*), sum(v) FROM l RIGHT JOIN r ON l.k = r.k GROUP BY r.k",
         }) {
        ExpectMatchAllModes(con, sql);
    }
}

// Aggregates DuckDB binds through a bind callback (min/max over every type, sum/avg over DECIMAL)
// or swaps for sum_no_overflow from statistics run as the very kernels DuckDB would run, NULLs and
// grouped + ungrouped included, with and without pre-aggregation.
TEST_CASE("e2e: bound aggregates across types (pre-aggregate on and off)") {
    duckdb::DuckDB db(nullptr);
    duckdb::Connection con(db);
    con.Query("CREATE TABLE t(g VARCHAR, i INTEGER, b BIGINT, d4 DECIMAL(9,2), d8 DECIMAL(18,3), "
              "d16 DECIMAL(30,4), f DOUBLE, s VARCHAR, dt DATE)");
    con.Query("INSERT INTO t VALUES "
              "('x', 1, 10, 1.25, 100.125, 12345678901234.5678, 0.5, 'banana', DATE '2024-03-01'), "
              "('x', -7, 20, 3.50, -2.500, -1.0001, 1.25, 'a long string that is not inlined', DATE '2023-12-31'), "
              "('y', 4, NULL, NULL, 7.000, 3.3333, NULL, NULL, NULL), "
              "('y', NULL, 40, 9.99, NULL, NULL, -3.0, 'cherry', DATE '2025-01-15'), "
              "('z', NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL)");
    const std::string aggs = "min(i), max(i), sum(i), avg(i), min(b), max(b), sum(b), "
                             "min(d4), max(d4), sum(d4), avg(d4), sum(d8), avg(d8), sum(d16), avg(d16), "
                             "min(f), max(f), min(s), max(s), min(dt), max(dt), count(s)";
    for (bool pa : {true, false}) {
        ExpectMatch(con, "SELECT g, " + aggs + " FROM t GROUP BY g", /*ordered=*/false, {}, pa);
        ExpectMatch(con, "SELECT " + aggs + " FROM t", /*ordered=*/false, {}, pa);
    }
}

// Statistics on a local table prove sum(INTEGER) cannot overflow an int64, so DuckDB binds
// sum_no_overflow; the plan keeps that name so the stage runs the int64 kernel too.
TEST_CASE("structure: sum_no_overflow survives into the plan") {
    duckdb::DuckDB db(nullptr);
    duckdb::Connection con(db);
    con.Query("CREATE TABLE t(g INTEGER, i INTEGER)");
    con.Query("INSERT INTO t VALUES (1, 5), (1, 6), (2, 7)");
    for (bool pa : {true, false}) {
        auto plan = BuildPhysicalPlan(con, "SELECT g, sum(i) FROM t GROUP BY g", Cfg(pa)).unwrap();
        bool found = false;
        for (const auto &stage : plan->stages) {
            for (const auto &op : stage->pipeline.operators) {
                if (op->type != exec::OpType::AGGREGATE) {
                    continue;
                }
                for (const auto &spec : static_cast<const exec::AggregateTemplate &>(*op).aggregates) {
                    found = found || spec.func_name == "sum_no_overflow";
                }
            }
        }
        CHECK(found);
        ExpectMatch(con, "SELECT g, sum(i) FROM t GROUP BY g", /*ordered=*/false, {}, pa);
    }
}

// A real parquet source's footer statistics (DECIMAL and DATE bounds included) and its exact row
// count reach DuckDB's optimizer, so it proves the sums cannot overflow an int64 and binds
// sum_no_overflow; the stages then run that kernel and the result still matches DuckDB.
TEST_CASE("e2e: remote parquet stats enable sum_no_overflow") {
    namespace fs = std::filesystem;
    const fs::path dir = fs::temp_directory_path() / "plume_test_remote_stats";
    fs::create_directories(dir);
    const std::string path = (dir / "t.parquet").string();
    duckdb::DuckDB db(nullptr);
    duckdb::Connection con(db);
    CHECK(!con.Query("COPY (SELECT (range % 7)::INTEGER AS g, (range - 500)::INTEGER AS i, "
                     "((range % 1000) / 100)::DECIMAL(9,2) AS d9, (range * 1.25)::DECIMAL(18,2) AS d18, "
                     "DATE '2024-01-01' + (range % 365)::INTEGER AS dt FROM range(5000)) TO '" + path +
                     "' (FORMAT PARQUET, ROW_GROUP_SIZE 1024)")->HasError());

    auto src = CreateRemoteParquetSource("pq_stats", {"file://" + path});
    RemoteResolver resolver(AutoFetcher(), 2);
    CHECK(src->Resolve(resolver).is_ok());
    CHECK(resolver.Execute().is_ok());
    CHECK(src->col_stats.size() == 5);
    CHECK(src->col_stats[2].has_min && src->col_stats[2].min_value == duckdb::Value::DECIMAL(0, 9, 2));
    CHECK(src->col_stats[3].has_max && src->col_stats[3].max_value.type() == duckdb::LogicalType::DECIMAL(18, 2));
    CHECK(src->col_stats[4].has_min && src->col_stats[4].min_value == duckdb::Value::DATE(2024, 1, 1));

    auto catalog = std::make_shared<SourceCatalog>();
    CHECK(catalog->Add(src).is_ok());
    auto registry = duckdb::make_shared_ptr<PlumeRemoteInfo>();
    registry->catalog = catalog;
    RegisterPlumeRemote(con, std::move(registry));

    const std::string body = "g, sum(i), sum(d9), sum(d18), avg(d18), min(dt), max(dt) FROM %s "
                             "WHERE dt >= DATE '2024-03-01' GROUP BY g";
    auto with = [&](const std::string &from) { return duckdb::StringUtil::Format("SELECT " + body, from); };
    for (bool pa : {true, false}) {
        auto plan = BuildPhysicalPlan(con, with("plume_remote('pq_stats')"), Cfg(pa)).unwrap();
        size_t no_overflow = 0;
        for (const auto &stage : plan->stages) {
            for (const auto &op : stage->pipeline.operators) {
                if (op->type != exec::OpType::AGGREGATE) {
                    continue;
                }
                for (const auto &spec : static_cast<const exec::AggregateTemplate &>(*op).aggregates) {
                    no_overflow += spec.func_name == "sum_no_overflow";
                }
            }
        }
        CHECK(no_overflow == 3); // sum(i), sum(d9), sum(d18); avg's partial sum is Plume's own

        MockRuntime runtime(con);
        auto plume_rows = PlumeRows(runtime.Run(*plan));
        auto duck_rows = DuckRows(con, with("read_parquet('" + path + "')"));
        std::sort(plume_rows.begin(), plume_rows.end());
        std::sort(duck_rows.begin(), duck_rows.end());
        CHECK(plume_rows == duck_rows);
    }
    fs::remove_all(dir);
}

// Grouping by wide, mixed keys (long and short strings, NULLs, decimals, dates, -0.0 vs 0.0) into
// more groups than one output chunk holds, single- and two-phase, with and without splits.
TEST_CASE("e2e: group by wide mixed keys, many groups") {
    duckdb::DuckDB db(nullptr);
    duckdb::Connection con(db);
    con.Query("CREATE TABLE w AS SELECT i, "
              "CASE WHEN i % 11 = 0 THEN NULL ELSE i % 3001 END AS k1, "
              "CASE WHEN i % 13 = 0 THEN NULL ELSE 'customer#' || lpad((i % 3001)::VARCHAR, 9, '0') || "
              "  repeat('x', (i % 3001) % 40) END AS name, "
              "CASE WHEN i % 3 = 0 THEN 'ab' ELSE 'cd' END AS short, "
              "((i % 3001) * 1.25)::DECIMAL(15,2) AS bal, DATE '2020-01-01' + (i % 7)::INTEGER AS dt, "
              "CASE WHEN i % 2 = 0 THEN 0.0::DOUBLE ELSE -0.0::DOUBLE END AS z, "
              "(i * 0.5)::DECIMAL(12,2) AS v FROM range(30000) t(i)");
    for (const char *sql : {"SELECT k1, name, short, bal, dt, z, sum(v), count(*), min(name) FROM w "
                            "GROUP BY k1, name, short, bal, dt, z",
                            "SELECT name, count(*), max(v) FROM w GROUP BY name",
                            "SELECT short, k1 IS NULL AS n, avg(v) FROM w GROUP BY short, n",
                            // DISTINCT dedup over long/NULL strings, many values, per group and global
                            "SELECT short, count(DISTINCT name), count(DISTINCT k1), sum(DISTINCT bal), count(*) "
                            "FROM w GROUP BY short",
                            "SELECT dt, count(DISTINCT z), count(DISTINCT name), sum(DISTINCT v) FROM w GROUP BY dt",
                            "SELECT count(DISTINCT name), count(DISTINCT i), sum(DISTINCT bal) FROM w"}) {
        for (bool pa : {true, false}) {
            for (uint32_t splits : {1u, 4u}) {
                ExpectMatch(con, sql, /*ordered=*/false, {}, pa, splits, /*target_rows_per_split=*/1 << 12);
            }
        }
    }
}

TEST_CASE("e2e: hash join kinds over duplicate, NULL and long string keys") {
    duckdb::DuckDB db(nullptr);
    duckdb::Connection con(db);
    // b: key 0 has a chain longer than a vector (3000 rows), NULL keys, long string payloads/keys.
    con.Query("CREATE TABLE b AS SELECT CASE WHEN i < 3000 THEN 0 WHEN i % 17 = 0 THEN NULL ELSE i % 700 END AS k, "
              "'build-row-' || lpad(i::VARCHAR, 6, '0') || repeat('y', i % 30) AS s, i AS v, "
              "CASE WHEN i % 5 = 0 THEN NULL ELSE 'key-' || (i % 50)::VARCHAR || repeat('z', 20) END AS sk "
              "FROM range(6000) t(i)");
    con.Query("CREATE TABLE p AS SELECT CASE WHEN i % 13 = 0 THEN NULL WHEN i < 3 THEN 0 ELSE i % 900 END AS k, "
              "i * 3 AS v, CASE WHEN i % 7 = 0 THEN NULL ELSE 'key-' || (i % 60)::VARCHAR || repeat('z', 20) END AS sk "
              "FROM range(5000) t(i)");
    for (const char *sql : {
             "SELECT p.k, p.v, b.s, b.v FROM p JOIN b ON p.k = b.k",
             "SELECT p.k, p.v, b.s FROM p LEFT JOIN b ON p.k = b.k",
             "SELECT p.k, p.v, b.s FROM p FULL OUTER JOIN b ON p.k = b.k",
             "SELECT p.v, b.v FROM b RIGHT JOIN p ON p.k = b.k",
             "SELECT p.v FROM p WHERE p.k IN (SELECT k FROM b)",
             "SELECT p.v FROM p WHERE p.k NOT IN (SELECT k FROM b)",
             "SELECT p.v FROM p WHERE p.k NOT IN (SELECT k FROM b WHERE k IS NOT NULL)",
             "SELECT p.v FROM p WHERE p.k NOT IN (SELECT k FROM b WHERE v < 0)",       // empty build side
             "SELECT p.v, p.k IN (SELECT k FROM b WHERE k IS NULL) FROM p",            // only NULL build keys
             "SELECT p.v FROM p WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.k = p.k)",
             "SELECT b.v FROM b WHERE EXISTS (SELECT 1 FROM p WHERE p.k = b.k)",
             "SELECT b.v FROM b WHERE NOT EXISTS (SELECT 1 FROM p WHERE p.k = b.k)",
             // residuals
             "SELECT p.v, b.v FROM p JOIN b ON p.k = b.k AND b.v > p.v + 2000",
             "SELECT p.v, b.v FROM p LEFT JOIN b ON p.k = b.k AND b.v < p.v",
             "SELECT p.v, b.v FROM p FULL OUTER JOIN b ON p.k = b.k AND b.v < p.v",
             "SELECT p.v FROM p WHERE EXISTS (SELECT 1 FROM b WHERE b.k = p.k AND b.v > p.v)",
             "SELECT p.v FROM p WHERE NOT EXISTS (SELECT 1 FROM b WHERE b.k = p.k AND b.v > p.v)",
             // composite and string keys, NULL-matching keys
             "SELECT p.v, b.v FROM p JOIN b ON p.sk = b.sk AND p.k = b.k",
             "SELECT p.v, b.s FROM p LEFT JOIN b ON p.sk = b.sk",
             "SELECT p.v, b.v FROM p JOIN b ON p.sk IS NOT DISTINCT FROM b.sk AND p.k = b.k",
             // correlated subqueries (DELIM joins, NOT DISTINCT FROM on the correlated column)
             "SELECT p.k, p.v, (SELECT count(*) FROM b WHERE b.k = p.k) FROM p",
             "SELECT p.sk, (SELECT max(b.v) FROM b WHERE b.sk = p.sk) FROM p",
             "SELECT p.v FROM p WHERE p.v > (SELECT avg(b.v) FROM b WHERE b.k = p.k)",
         }) {
        for (uint32_t splits : {1u, 4u}) {
            ExpectMatch(con, sql, /*ordered=*/false, {}, /*pre_aggregate=*/true, splits,
                        /*target_rows_per_split=*/1 << 11);
        }
    }
}

int main() { return plume_test::RunAll(); }

TEST_CASE("e2e: set operations (UNION [ALL], INTERSECT, EXCEPT), serial and split") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    for (const char *sql : {
             "SELECT cust, region FROM orders UNION ALL SELECT c_id, name FROM customers",
             "SELECT cust FROM orders UNION SELECT c_id FROM customers",
             "SELECT cust FROM orders UNION ALL SELECT c_id FROM customers UNION ALL SELECT t_id FROM tiers",
             "SELECT cust FROM orders UNION ALL SELECT cust FROM orders",
             "SELECT cust FROM orders INTERSECT SELECT c_id FROM customers",
             "SELECT cust FROM orders EXCEPT SELECT c_id FROM customers",
             "SELECT region, count(*) FROM (SELECT region FROM orders WHERE amount > 20 "
             "UNION ALL SELECT name FROM customers) t GROUP BY region",
         }) {
        ExpectMatch(con, sql, /*ordered=*/false);
        ExpectMatch(con, sql, /*ordered=*/false, {}, /*pre_aggregate=*/true, /*max_splits=*/4,
                    /*target_rows_per_split=*/2);
    }
}

TEST_CASE("e2e: DISTINCT and DISTINCT ON") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    ExpectMatch(con, "SELECT DISTINCT region FROM orders", false);
    ExpectMatch(con, "SELECT DISTINCT cust, region FROM orders", false, {}, true, 4, 2);
    ExpectMatch(con, "SELECT count(*) FROM (SELECT DISTINCT cust FROM orders) t", false, {}, true, 4, 2);
    // every region has a single value of the non-key column here, so any pick is deterministic
    ExpectMatch(con, "SELECT DISTINCT ON (tier) tier, tier * 2 FROM customers", false);
}

TEST_CASE("e2e: ROLLUP / GROUPING SETS / CUBE with GROUPING()") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    for (const char *sql : {
             "SELECT region, cust, sum(amount), count(*) FROM orders GROUP BY ROLLUP (region, cust)",
             "SELECT region, cust, avg(amount), grouping(region), grouping(region, cust) "
             "FROM orders GROUP BY CUBE (region, cust)",
             "SELECT region, cust, max(amount) FROM orders GROUP BY GROUPING SETS ((region), (cust), ())",
         }) {
        ExpectMatch(con, sql, /*ordered=*/false, {}, /*pre_aggregate=*/true);
        ExpectMatch(con, sql, /*ordered=*/false, {}, /*pre_aggregate=*/false);
        ExpectMatch(con, sql, /*ordered=*/false, {}, /*pre_aggregate=*/true, 4, 2);
    }
}

TEST_CASE("e2e: window functions") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    for (const char *sql : {
             "SELECT o_id, region, sum(amount) OVER (PARTITION BY region) FROM orders",
             "SELECT o_id, avg(amount) OVER (PARTITION BY cust), count(*) OVER () FROM orders",
             "SELECT o_id, rank() OVER (PARTITION BY region ORDER BY amount DESC), "
             "dense_rank() OVER (ORDER BY cust), row_number() OVER (PARTITION BY cust ORDER BY o_id) FROM orders",
             "SELECT o_id, sum(amount) OVER (PARTITION BY region ORDER BY o_id "
             "ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW) FROM orders",
             "SELECT o_id, max(amount) OVER (ORDER BY cust) FROM orders", // RANGE frame: peers included
             "SELECT region, sum(amount), rank() OVER (ORDER BY sum(amount) DESC) FROM orders GROUP BY region",
         }) {
        ExpectMatch(con, sql, /*ordered=*/false);
        ExpectMatch(con, sql, /*ordered=*/false, {}, /*pre_aggregate=*/true, 4, 2);
    }
}

TEST_CASE("e2e: string concatenation") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    ExpectMatch(con, "SELECT concat('r:', region, NULL), region || '-' || o_id::VARCHAR FROM orders", false);
}

TEST_CASE("e2e: global aggregate over an empty intermediate result") {
    duckdb::DuckDB db(nullptr);
    auto con = MakeDb(db);
    ExpectMatch(con, "SELECT count(*), sum(amount) FROM orders WHERE amount > 1000", false);
    ExpectMatch(con, "SELECT count(*) FROM orders o, customers c WHERE o.cust = c.c_id AND c.tier > 10", false,
                {}, true, 4, 2);
}

TEST_CASE("e2e: stages that must run on an empty input (optional bindings)") {
    duckdb::DuckDB db(nullptr);
    duckdb::Connection con(db);
    con.Query("CREATE TABLE p AS SELECT i % 50 AS k, i AS v FROM range(3000) t(i)");
    con.Query("CREATE TABLE e (k BIGINT, v BIGINT)");
    for (const char *sql : {
             "SELECT count(*), sum(v) FROM e",
             "SELECT count(*) FROM p WHERE v < 0",
             "SELECT p.k, p.v, e.v FROM p LEFT JOIN e ON p.k = e.k",
             "SELECT p.k, e.v FROM e RIGHT JOIN p ON p.k = e.k",
             "SELECT p.k, e.v FROM p FULL OUTER JOIN e ON p.k = e.k",
             "SELECT p.v FROM p WHERE NOT EXISTS (SELECT 1 FROM e WHERE e.k = p.k)",
             "SELECT p.v FROM p WHERE p.k NOT IN (SELECT k FROM e)",
             "SELECT p.k, (SELECT count(*) FROM e WHERE e.k = p.k) FROM p",
             "SELECT p.k, e.v FROM p JOIN e ON p.k = e.k",                // nothing to run
             "SELECT count(*) FROM p JOIN e ON p.k = e.k",                 // ...but the count must
         }) {
        for (uint32_t splits : {1u, 4u}) {
            ExpectMatch(con, sql, /*ordered=*/false, {}, /*pre_aggregate=*/true, splits,
                        /*target_rows_per_split=*/1 << 9);
        }
    }

    // Only the inputs a stage can run without are bound `optional`.
    auto opts = [&con](const std::string &sql) {
        auto plan = BuildPhysicalPlan(con, sql).unwrap();
        auto comp = BuildDandelionComposition(con, *plan, "q", PlannerConfig{}).unwrap();
        size_t n = 0;
        for (size_t pos = comp.dsl.find("optional"); pos != std::string::npos;
             pos = comp.dsl.find("optional", pos + 1)) {
            n++;
        }
        return n;
    };
    CHECK(opts("SELECT p.k, e.v FROM p JOIN e ON p.k = e.k") == 0);
    CHECK(opts("SELECT count(*), sum(v) FROM e") == 2); // partial + final aggregate
    CHECK(opts("SELECT p.k, e.v FROM p LEFT JOIN e ON p.k = e.k") == 1);
}

TEST_CASE("DetectFileSources: a FROM list continues after a JOIN ... ON (...)") {
    duckdb::DuckDB db(nullptr);
    duckdb::Connection con(db);
    auto count = [](const std::string &s, const std::string &needle) {
        size_t n = 0;
        for (size_t pos = s.find(needle); pos != std::string::npos; pos = s.find(needle, pos + 1)) {
            n++;
        }
        return n;
    };
    const std::string sql = "SELECT a, b FROM 'http://h/a.parquet' AS x "
                            "LEFT OUTER JOIN 'http://h/b.parquet' AS y ON (x.k = y.k AND x.j = y.j), "
                            "'http://h/c.parquet' AS z "
                            "WHERE x.a IN (SELECT a FROM 'http://h/d.parquet' d, 'http://h/e.parquet' e) "
                            "AND z.b = 'http://h/not_a_source.parquet'";
    auto rewritten = DetectFileSources(con, sql).unwrap();
    CHECK(count(rewritten, "plume_remote(") == 5);
    CHECK(count(rewritten, "'http://h/not_a_source.parquet'") == 1);
    CHECK(count(rewritten, "plume_remote('http://h/not_a_source.parquet')") == 0);
}

