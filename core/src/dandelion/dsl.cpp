#include "plume/dandelion/dsl.hpp"

#include <set>

// The stdio output Plume's functions declare in addition to their own outputs (debugging).
#ifdef PLUME_DSL_STDIO
#define STDIO_OUTPUT ", stdio"
#else
#define STDIO_OUTPUT ""
#endif

namespace plume::dandelion {

namespace {

void AppendItem(std::string &list, const std::string &item) {
    if (!list.empty()) {
        list += ", ";
    }
    list += item;
}

} // namespace

std::string FunctionName(Function f) {
    switch (f) {
    case Function::HTTP:
        return "HTTP";
    case Function::PlumeStage:
        return "plume_stage";
    case Function::PlumePqStage:
        return "plume_pq_stage";
    case Function::PlumeCsvStage:
        return "plume_csv_stage";
    case Function::PlumePqPrepare:
        return "plume_pq_prepare";
    case Function::PlumeCsvPrepare:
        return "plume_csv_prepare";
    case Function::PlumeDfCombine:
        return "plume_df_combine";
    case Function::PlumePlanner:
        return "plume_planner";
    }
    return "";
}

std::string FunctionDecl(Function f) {
    switch (f) {
    case Function::HTTP:
        return "function HTTP (requests) => (headers, bodies);";
    case Function::PlumeStage:
        return "function plume_stage (template, inData, inData2) => (outData, dynFilter" STDIO_OUTPUT ");";
    case Function::PlumePqStage:
        return "function plume_pq_stage (template, regionInfo, inBuffers, dynFilter) => "
               "(outData, dynFilter" STDIO_OUTPUT ");";
    case Function::PlumeCsvStage:
        return "function plume_csv_stage (template, chunkInfo, inBuffers) => (outData, dynFilter" STDIO_OUTPUT ");";
    case Function::PlumePqPrepare:
        return "function plume_pq_prepare (config, footer, url, dynFilter) => (region, chunkReq" STDIO_OUTPUT ");";
    case Function::PlumeCsvPrepare:
        return "function plume_csv_prepare (config, header, url) => (chunkInfo, chunkReq" STDIO_OUTPUT ");";
    case Function::PlumeDfCombine:
        return "function plume_df_combine (dynFilter) => (combDynFilter" STDIO_OUTPUT ");";
    case Function::PlumePlanner:
        return "metafunction plume_planner (cfg, plan_in);";
    }
    return "";
}

bool FunctionIsReduction(Function f) {
    return f == Function::PlumeDfCombine;
}

bool FunctionIsMeta(Function f) {
    return f == Function::PlumePlanner;
}

std::string ShardingName(Sharding s) {
    switch (s) {
    case Sharding::All:
        return "all";
    case Sharding::Keyed:
        return "keyed";
    case Sharding::Each:
        return "each";
    case Sharding::AnyKeyed:
        return "anyKeyed";
    case Sharding::AnyEach:
        return "anyEach";
    case Sharding::ReduceAll:
        return "reduceAll";
    case Sharding::ReduceKeyed:
        return "reduceKeyed";
    }
    return "";
}

std::string JoinStrategyName(JoinStrategy s) {
    switch (s) {
    case JoinStrategy::Inner:
        return "inner";
    case JoinStrategy::Left:
        return "left";
    case JoinStrategy::Right:
        return "right";
    case JoinStrategy::Full:
        return "full";
    case JoinStrategy::Cross:
        return "cross";
    }
    return "";
}

//===----------------------------------------------------------------------===//
// FunctionCall
//===----------------------------------------------------------------------===//

FunctionCall::FunctionCall(Function f) : f_(f) {}

void FunctionCall::AddInput(const std::string &param, Sharding sharding, const std::vector<std::string> &input_vars,
                            bool optional, const std::string &reduce_feedback) {
    std::string vars;
    for (const auto &var : input_vars) {
        AppendItem(vars, var);
    }
    if (input_vars.size() != 1) {
        vars = "{" + vars + "}";
    }

    std::string input = param + " = " + (optional ? "optional " : "") + ShardingName(sharding) + " " + vars;
    if (!reduce_feedback.empty()) {
        input += "<" + reduce_feedback;
    }
    AppendItem(in_, input);
}

void FunctionCall::AddMetaInput(const std::string &input_var) {
    AppendItem(meta_in_, input_var);
}

void FunctionCall::AddOutput(const std::string &output, const std::string &output_var) {
    AppendItem(out_, output_var + " = " + output);
}

void FunctionCall::AddMetaOutput(const std::string &output_var) {
    AppendItem(out_, output_var);
}

void FunctionCall::SetJoinOrder(const std::string &first_param,
                                const std::vector<std::pair<JoinStrategy, std::string>> &joined_params) {
    join_order_ = first_param;
    for (const auto &[strategy, param] : joined_params) {
        join_order_ += " " + JoinStrategyName(strategy) + " " + param;
    }
}

std::string FunctionCall::ToDSL() const {
    const std::string keyword = FunctionIsReduction(f_) ? "reduce " : "";
    const std::string meta_in = FunctionIsMeta(f_) ? "(" + meta_in_ + ")" : "";
    const std::string join_order = join_order_.empty() ? "" : " by " + join_order_;
    return keyword + FunctionName(f_) + " (" + in_ + ")" + meta_in + " => (" + out_ + ")" + join_order + ";";
}

//===----------------------------------------------------------------------===//
// Composition
//===----------------------------------------------------------------------===//

Composition::Composition(std::string name) : name_(std::move(name)) {}

void Composition::AddInput(const std::string &input_var) {
    AppendItem(in_, input_var);
}

void Composition::AddOutput(const std::string &output_var) {
    AppendItem(out_, output_var);
}

void Composition::AddCall(FunctionCall call) {
    calls_.push_back(std::move(call));
}

std::string Composition::ToDSL() const {
    std::set<Function> functions; // declared in the order of the enum
    for (const auto &call : calls_) {
        functions.insert(call.GetFunction());
    }

    std::string dsl;
    for (Function f : functions) {
        dsl += FunctionDecl(f) + "\n";
    }
    dsl += "\ncomposition " + name_ + " (" + in_ + ") => (" + out_ + ") {\n";
    for (const auto &call : calls_) {
        dsl += "  " + call.ToDSL() + "\n";
    }
    return dsl + "}\n";
}

} // namespace plume::dandelion
