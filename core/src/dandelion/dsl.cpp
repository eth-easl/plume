#include "plume/dandelion/dsl.hpp"

#include <algorithm>
#include <sstream>

namespace plume::dandelion {

namespace {

#ifdef PLUME_DSL_STDIO
constexpr const char *kExtraOutputs = ", stdio";
#else
constexpr const char *kExtraOutputs = "";
#endif

std::string Join(const std::vector<std::string> &items) {
    std::string out;
    for (size_t i = 0; i < items.size(); i++) {
        out += (i ? ", " : "") + items[i];
    }
    return out;
}

std::string InputToDSL(const Input &in) {
    std::string out = (in.optional ? "optional " : "") + in.mode + " ";
    if (in.sets.size() == 1 && !in.grouped) {
        return out + in.sets[0];
    }
    return out + "{" + Join(in.sets) + "}";
}

std::vector<OutputBinding> WithDynFilter(std::vector<OutputBinding> outputs, const std::string &dyn_filter) {
    if (!dyn_filter.empty()) {
        outputs.push_back({dyn_filter, "dynFilter"});
    }
    return outputs;
}

// Declarations are written in this order.
const std::vector<const FunctionDecl *> &AllDecls() {
    static const std::vector<const FunctionDecl *> decls = {&kHttp, &kPlumeStage, &kPlumeCsvStage, &kPlumePqPrepare,
                                                            &kPlumePqStage, &kPlumeDfCombine, &kPlumePlanner};
    return decls;
}

} // namespace

const FunctionDecl kHttp{"HTTP", {"requests"}, {"headers", "bodies"}, /*meta=*/false, /*builtin=*/true};
const FunctionDecl kPlumeStage{"plume_stage", {"template", "inData", "inData2"}, {"outData", "dynFilter"}};
const FunctionDecl kPlumeCsvStage{"plume_csv_stage", {"template", "chunkInfo", "inBuffers"}, {"outData", "dynFilter"}};
const FunctionDecl kPlumePqPrepare{"plume_pq_prepare", {"config", "footer", "url", "dynFilter"}, {"region", "chunkReq"}};
const FunctionDecl kPlumePqStage{
    "plume_pq_stage", {"template", "regionInfo", "inBuffers", "dynFilter"}, {"outData", "dynFilter"}};
const FunctionDecl kPlumeDfCombine{"plume_df_combine", {"dynFilter"}, {"combDynFilter"}};
const FunctionDecl kPlumePlanner{"plume_planner", {"cfg", "plan_in"}, {}, /*meta=*/true};

std::string FunctionDecl::ToDSL() const {
    if (meta) {
        return "metafunction " + name + " (" + Join(inputs) + ");\n";
    }
    return "function " + name + " (" + Join(inputs) + ") => (" + Join(outputs) + (builtin ? "" : kExtraOutputs) +
           ");\n";
}

Input All(std::string set, bool optional) { return {"all", {std::move(set)}, optional}; }
Input Keyed(std::string set, bool optional) { return {"keyed", {std::move(set)}, optional}; }
Input Each(std::string set) { return {"each", {std::move(set)}}; }
Input AnyKeyed(std::string set) { return {"anyKeyed", {std::move(set)}}; }

std::string FunctionCall::ToDSL() const {
    std::string out;
    if (!note.empty()) {
        std::string line = note;
        std::replace_if(line.begin(), line.end(), [](char c) { return c == '\n' || c == '\r'; }, ' ');
        out += "  // " + line + "\n";
    }
    out += "  " + decl->name + " (";
    for (size_t i = 0; i < inputs.size(); i++) {
        out += (i ? ", " : "") + inputs[i].param + " = ";
        // A metafunction param binds exactly one set as a whole, the grammar has no mode for it.
        out += decl->meta ? inputs[i].input.sets.at(0) : InputToDSL(inputs[i].input);
    }
    out += ")";
    if (decl->meta) {
        out += "(" + Join(meta_inputs) + ")";
    }
    out += " => (";
    for (size_t i = 0; i < outputs.size(); i++) {
        out += (i ? ", " : "") + outputs[i].var;
        if (!outputs[i].param.empty()) {
            out += " = " + outputs[i].param;
        }
    }
    out += ")";
    if (!join.empty()) {
        out += " by " + join;
    }
    return out + ";\n";
}

FunctionCall Http(Input requests, std::string bodies) {
    return {&kHttp, {{"requests", std::move(requests)}}, {}, {{std::move(bodies), "bodies"}}, {}};
}

FunctionCall PlumeStage(const std::string &templ, Input in, std::optional<Input> in2, std::string out,
                        const std::string &dyn_filter, const std::string &join) {
    FunctionCall call{&kPlumeStage, {{"template", All(templ)}, {"inData", std::move(in)}}, {},
                      WithDynFilter({{std::move(out), "outData"}}, dyn_filter), {}};
    if (in2) {
        call.inputs.push_back({"inData2", std::move(*in2)});
    }
    if (!join.empty()) {
        call.join = "inData " + join + " inData2";
    }
    return call;
}

FunctionCall PlumeCsvStage(const std::string &templ, Input chunk_info, Input buffers, std::string out,
                           const std::string &dyn_filter) {
    return {&kPlumeCsvStage,
            {{"template", All(templ)}, {"chunkInfo", std::move(chunk_info)}, {"inBuffers", std::move(buffers)}},
            {},
            WithDynFilter({{std::move(out), "outData"}}, dyn_filter),
            "chunkInfo inner inBuffers"};
}

FunctionCall PlumePqPrepare(Input config, Input footer, Input url, std::optional<Input> dyn_filter,
                            std::string region, std::string chunk_req) {
    FunctionCall call{&kPlumePqPrepare,
                      {{"config", std::move(config)}, {"footer", std::move(footer)}, {"url", std::move(url)}},
                      {},
                      {{std::move(region), "region"}, {std::move(chunk_req), "chunkReq"}},
                      "footer inner url"};
    if (dyn_filter) {
        call.inputs.push_back({"dynFilter", std::move(*dyn_filter)});
    }
    return call;
}

FunctionCall PlumePqStage(const std::string &templ, Input region, Input buffers, std::optional<Input> dyn_filter_in,
                          std::string out, const std::string &dyn_filter) {
    FunctionCall call{&kPlumePqStage,
                      {{"template", All(templ)}, {"regionInfo", std::move(region)}, {"inBuffers", std::move(buffers)}},
                      {},
                      WithDynFilter({{std::move(out), "outData"}}, dyn_filter),
                      "regionInfo inner inBuffers"};
    if (dyn_filter_in) {
        call.inputs.push_back({"dynFilter", std::move(*dyn_filter_in)});
    }
    return call;
}

FunctionCall PlumeDfCombine(Input dyn_filter, std::string out) {
    return {&kPlumeDfCombine, {{"dynFilter", std::move(dyn_filter)}}, {}, {{std::move(out), "combDynFilter"}}, {}};
}

FunctionCall PlumePlanner(const std::string &cfg, const std::string &plan, std::vector<std::string> held_sets,
                          std::string result) {
    return {&kPlumePlanner, {{"cfg", All(cfg)}, {"plan_in", All(plan)}}, std::move(held_sets), {{std::move(result), ""}},
            {}};
}

std::string Composition::ToDSL() const {
    std::ostringstream out;
    for (const FunctionDecl *decl : AllDecls()) {
        if (std::any_of(calls.begin(), calls.end(), [&](const FunctionCall &c) { return c.decl == decl; })) {
            out << decl->ToDSL();
        }
    }
    out << "\ncomposition " << name << " (" << Join(inputs) << ") => (" << Join(outputs) << ") {\n";
    for (const auto &call : calls) {
        out << call.ToDSL();
    }
    out << "}\n";
    return out.str();
}

} // namespace plume::dandelion
