#include "test_util.hpp"

#include "plume/dandelion/dsl.hpp"

#include <string>

using namespace plume::dandelion;

TEST_CASE("dsl: Plume functions declare the stdio output, the runtime's HTTP does not") {
#ifdef PLUME_DSL_STDIO
    CHECK(FunctionDecl(Function::PlumeStage) ==
          "function plume_stage (template, inData, inData2) => (outData, dynFilter, stdio);");
#else
    CHECK(FunctionDecl(Function::PlumeStage) ==
          "function plume_stage (template, inData, inData2) => (outData, dynFilter);");
#endif
    CHECK(FunctionDecl(Function::HTTP) == "function HTTP (requests) => (headers, bodies);");
}

TEST_CASE("dsl: a join stage over two keyed inputs") {
    FunctionCall call(Function::PlumeStage);
    call.AddInput("template", Sharding::All, {"st_2"});
    call.AddInput("inData", Sharding::Keyed, {"out_0"});
    call.AddInput("inData2", Sharding::Keyed, {"out_1"}, /*optional=*/true);
    call.AddOutput("outData", "out_2");
    call.AddOutput("dynFilter", "dfltr_2");
    call.SetJoinOrder("inData", {{JoinStrategy::Left, "inData2"}});
    CHECK(call.ToDSL() == "plume_stage (template = all st_2, inData = keyed out_0, inData2 = optional keyed out_1) "
                          "=> (out_2 = outData, dfltr_2 = dynFilter) by inData left inData2;");
}

TEST_CASE("dsl: a join order may chain more than two inputs") {
    FunctionCall call(Function::PlumePqPrepare);
    call.AddInput("config", Sharding::Keyed, {"a"});
    call.AddInput("footer", Sharding::Keyed, {"b"});
    call.AddInput("url", Sharding::Keyed, {"c"});
    call.AddOutput("region", "r");
    call.SetJoinOrder("config", {{JoinStrategy::Inner, "footer"}, {JoinStrategy::Full, "url"}});
    CHECK(call.ToDSL() == "plume_pq_prepare (config = keyed a, footer = keyed b, url = keyed c) => (r = region) "
                          "by config inner footer full url;");
}

TEST_CASE("dsl: several sets are grouped in braces") {
    FunctionCall call(Function::PlumePqStage);
    call.AddInput("dynFilter", Sharding::All, {"dfltr_1", "dfltrc_2"});
    call.AddOutput("outData", "out_0");
    CHECK(call.ToDSL() == "plume_pq_stage (dynFilter = all {dfltr_1, dfltrc_2}) => (out_0 = outData);");
}

TEST_CASE("dsl: a reduction names the output fed back into its input") {
    FunctionCall call(Function::PlumeDfCombine);
    call.AddInput("dynFilter", Sharding::ReduceAll, {"dfltr_1"}, /*optional=*/false, "combDynFilter");
    call.AddOutput("combDynFilter", "dfltrc_1");
    CHECK(call.ToDSL() == "reduce plume_df_combine (dynFilter = reduceAll dfltr_1<combDynFilter) "
                          "=> (dfltrc_1 = combDynFilter);");
}

TEST_CASE("dsl: the planner metafunction takes the held sets as a second input list") {
    FunctionCall call(Function::PlumePlanner);
    call.AddInput("cfg", Sharding::All, {"plcfg"});
    call.AddInput("plan_in", Sharding::All, {"plan"});
    call.AddMetaInput("out_0");
    call.AddMetaInput("ftr_1");
    call.AddMetaOutput("result");
    CHECK(call.ToDSL() == "plume_planner (cfg = all plcfg, plan_in = all plan)(out_0, ftr_1) => (result);");
}

TEST_CASE("dsl: a composition declares the functions it applies once, in a fixed order") {
    FunctionCall planner(Function::PlumePlanner);
    planner.AddInput("cfg", Sharding::All, {"plcfg"});
    planner.AddMetaOutput("result");
    FunctionCall http(Function::HTTP);
    http.AddInput("requests", Sharding::Each, {"req_0"});
    http.AddOutput("bodies", "data_0");

    Composition comp("q");
    comp.AddInput("st_0");
    comp.AddInput("req_0");
    comp.AddOutput("out_0");
    comp.AddCall(planner);
    comp.AddCall(http);
    comp.AddCall(http);
    CHECK(comp.ToDSL() == "function HTTP (requests) => (headers, bodies);\n"
                          "metafunction plume_planner (cfg, plan_in);\n"
                          "\n"
                          "composition q (st_0, req_0) => (out_0) {\n"
                          "  plume_planner (cfg = all plcfg)() => (result);\n"
                          "  HTTP (requests = each req_0) => (data_0 = bodies);\n"
                          "  HTTP (requests = each req_0) => (data_0 = bodies);\n"
                          "}\n");
}

int main() {
    return plume_test::RunAll();
}
