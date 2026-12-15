#pragma once

#include <string>
#include <utility>
#include <vector>

namespace plume::dandelion {

// The functions a composition can apply.
enum class Function {
    HTTP,
    PlumeStage,
    PlumePqStage,
    PlumeCsvStage,
    PlumePqPrepare,
    PlumeCsvPrepare,
    PlumeDfCombine,
    PlumePlanner
};

std::string FunctionName(Function f);
std::string FunctionDecl(Function f);
bool FunctionIsReduction(Function f);
bool FunctionIsMeta(Function f);

// How the items of a function input are distributed among the function's invocations.
enum class Sharding {
    All,
    Keyed,
    Each,
    AnyKeyed,
    AnyEach,
    ReduceAll,
    ReduceKeyed
};

std::string ShardingName(Sharding s);

// Which keys of two keyed inputs get an invocation.
enum class JoinStrategy {
    Inner,
    Left,
    Right,
    Full,
    Cross
};

std::string JoinStrategyName(JoinStrategy s);

// One function application.
class FunctionCall {
public:
    explicit FunctionCall(Function f);

    // `optional`: the function also runs if the sets hold no item.
    // `reduce_feedback`: the output fed back into this input (reduce shardings only).
    void AddInput(const std::string &param, Sharding sharding, const std::vector<std::string> &input_vars,
        bool optional = false, const std::string &reduce_feedback = "");

    void AddMetaInput(const std::string &input_var);

    void AddOutput(const std::string &output, const std::string &output_var);

    void AddMetaOutput(const std::string &output_var);

    void SetJoinOrder(const std::string &first_param,
        const std::vector<std::pair<JoinStrategy, std::string>> &joined_params);

    Function GetFunction() const { return f_; }

    std::string ToDSL() const;

private:
    Function f_;
    std::string in_;
    std::string meta_in_;
    std::string out_;
    std::string join_order_;
};

class Composition {
public:
    explicit Composition(std::string name);

    void AddInput(const std::string &input_var);
    void AddOutput(const std::string &output_var);
    void AddCall(FunctionCall call);

    const std::string &Name() const { return name_; }

    // The declarations of the functions it applies, then the composition.
    std::string ToDSL() const;

private:
    std::string name_;
    std::string in_;
    std::string out_;
    std::vector<FunctionCall> calls_;
};

} // namespace plume::dandelion
