#include "test_util.hpp"

#include "plume/dandelion/dsl.hpp"

#include <string>

using namespace plume::dandelion;

TEST_CASE("dsl: Plume functions declare the stdio output, the runtime's HTTP does not") {
#ifdef PLUME_DSL_STDIO
    CHECK(kPlumeStage.ToDSL() == "function plume_stage (template, inData, inData2) => (outData, dynFilter, stdio);\n");
#else
    CHECK(kPlumeStage.ToDSL() == "function plume_stage (template, inData, inData2) => (outData, dynFilter);\n");
#endif
    CHECK(kHttp.ToDSL() == "function HTTP (requests) => (headers, bodies);\n");
}

TEST_CASE("dsl: a join stage over two keyed inputs") {
    const auto call = PlumeStage("st_2", Keyed("out_0"), Keyed("out_1", /*optional=*/true), "out_2", "dfltr_2", "left");
    CHECK(call.ToDSL() == "  plume_stage (template = all st_2, inData = keyed out_0, inData2 = optional keyed out_1) "
                          "=> (out_2 = outData, dfltr_2 = dynFilter) by inData left inData2;\n");
}

TEST_CASE("dsl: several sets are grouped in braces") {
    Input filters{"all", {"dfltr_1", "dfltrc_2"}};
    const auto call = PlumePqStage("st_0", Keyed("info_0"), Keyed("data_0"), filters, "out_0");
    CHECK(call.ToDSL() == "  plume_pq_stage (template = all st_0, regionInfo = keyed info_0, inBuffers = keyed data_0, "
                          "dynFilter = all {dfltr_1, dfltrc_2}) => (out_0 = outData) by regionInfo inner inBuffers;\n");
}

TEST_CASE("dsl: the planner metafunction takes the held sets as a second input list") {
    const auto call = PlumePlanner("plcfg", "plan", {"out_0", "ftr_1"}, "result");
    CHECK(call.ToDSL() == "  plume_planner (cfg = all plcfg, plan_in = all plan)(out_0, ftr_1) => (result);\n");
}

TEST_CASE("dsl: a composition declares the functions it applies, in a fixed order") {
    Composition comp;
    comp.name = "q";
    comp.inputs = {"st_0", "req_0"};
    comp.outputs = {"out_0"};
    comp.calls.push_back(Http(Each("req_0"), "data_0"));
    comp.calls.push_back(PlumePlanner("plcfg", "plan", {}, "result"));
    const std::string dsl = comp.ToDSL();
    CHECK(dsl.find("function HTTP (requests) => (headers, bodies);\nmetafunction plume_planner (cfg, plan_in);\n") == 0);
    CHECK(dsl.find("\ncomposition q (st_0, req_0) => (out_0) {\n  HTTP (requests = each req_0) => (data_0 = bodies);\n")
          != std::string::npos);
    CHECK(dsl.find("plume_stage") == std::string::npos);
}

int main() {
    return plume_test::RunAll();
}
