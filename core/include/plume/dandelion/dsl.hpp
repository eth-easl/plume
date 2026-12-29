#pragma once

#include <optional>
#include <string>
#include <vector>

namespace plume::dandelion {

// A function (or metafunction) a composition can apply.
struct FunctionDecl {
    std::string name;
    std::vector<std::string> inputs;
    std::vector<std::string> outputs;
    bool meta = false;
    bool builtin = false; // provided by the runtime (no stdio output)

    std::string ToDSL() const;
};

extern const FunctionDecl kHttp;
extern const FunctionDecl kPlumeStage;
extern const FunctionDecl kPlumeCsvStage;
extern const FunctionDecl kPlumePqPrepare;
extern const FunctionDecl kPlumePqStage;
extern const FunctionDecl kPlumeDfCombine;
extern const FunctionDecl kPlumePlanner;

// How a function input reads its set(s).
struct Input {
    std::string mode; // all, keyed, each, anyEach or anyKeyed
    std::vector<std::string> sets;
    // The function also runs if the set(s) hold no item.
    bool optional = false;
    // Lists the sets in braces even if there is only one.
    bool grouped = false;
};

Input All(std::string set, bool optional = false);
Input Keyed(std::string set, bool optional = false);
Input Each(std::string set);
Input AnyKeyed(std::string set);

struct Binding {
    std::string param;
    Input input;
};

struct OutputBinding {
    std::string var;
    std::string param;
};

// One function application.
struct FunctionCall {
    const FunctionDecl *decl = nullptr;
    std::vector<Binding> inputs;
    std::vector<std::string> meta_inputs; // metafunction only
    std::vector<OutputBinding> outputs;
    std::string join;                     // join strategy (empty = none)
    std::string note;                     // short note about what the application computes

    std::string ToDSL() const;
};

FunctionCall Http(Input requests, std::string bodies);
FunctionCall PlumeStage(const std::string &templ, Input in, std::optional<Input> in2, std::string out,
                        const std::string &dyn_filter = {}, const std::string &join = {});
FunctionCall PlumeCsvStage(const std::string &templ, Input chunk_info, Input buffers, std::string out,
                           const std::string &dyn_filter = {});
FunctionCall PlumePqPrepare(Input config, Input footer, Input url, std::optional<Input> dyn_filter,
                            std::string region, std::string chunk_req);
FunctionCall PlumePqStage(const std::string &templ, Input region, Input buffers, std::optional<Input> dyn_filter_in,
                          std::string out, const std::string &dyn_filter = {});
FunctionCall PlumeDfCombine(Input dyn_filter, std::string out);
FunctionCall PlumePlanner(const std::string &cfg, const std::string &plan, std::vector<std::string> held_sets,
                          std::string result);

struct Composition {
    std::string name;
    std::vector<std::string> inputs;
    std::vector<std::string> outputs;
    std::vector<FunctionCall> calls;

    // The declarations of the functions it applies, then the composition.
    std::string ToDSL() const;
};

} // namespace plume::dandelion
