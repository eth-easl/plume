#include "plume/functions/planner.hpp"

#include "plume/abi/abi.hpp"
#include "plume/common/serial.hpp"
#include "plume/dandelion/composition.hpp"
#include "plume/plan/planner.hpp"

#include <cstring>
#include <unordered_set>

// The first input set (index 0) should have one item containing the planner config.
#define SET_IDX_IN_CFG 0
// The second input set (index 1) should have one item containing the remaining logical plan.
#define SET_IDX_IN_PLAN 1

// The data inputs of the application (the held sets) are the first input sets of the planned
// composition. The planner passes the rest as plan input sets, which follow them: plan input set
// 0 holds the planner config, set 1 the updated remaining plan, the rest the data the round reads.

namespace plume::fn {

namespace {

DataBuffer Copy(const uint8_t *data, size_t size) {
    DataBuffer buf(size);
    if (size > 0) {
        std::memcpy(buf.mutable_data(), data, size);
    }
    return buf;
}

} // namespace

Result<void> RunPlanner() {
    TRY(auto cfg_data, abi::GetInputSingleton(SET_IDX_IN_CFG));
    TRY(auto cfg, TryCatch([&] {
        return DeserializeFromBytes<plan::PlannerConfig>(cfg_data.buffer.data(), cfg_data.buffer.size());
    }));

    TRY(auto plan_data, abi::GetInputSingleton(SET_IDX_IN_PLAN));
    TRY(auto plan, TryCatch([&] {
        return DeserializeFromBytes<plan::LogicalPlan>(plan_data.buffer.data(), plan_data.buffer.size());
    }));

    // The held sets are the materialized outputs and the prepared scan inputs the rest reads.
    TRY(auto set_metadata, abi::GetSetMetadataInputs());
    std::unordered_set<std::string> materialized;
    for (plan::NodeId n : plan.TopologicalOrder()) {
        if (plan[n].kind == plan::NodeKind::MATERIALIZED) {
            materialized.insert(plan[n].AsMaterialized().set_ident);
        }
    }
    std::vector<std::string> held_sets;
    for (const auto &set : set_metadata) {
        held_sets.push_back(set.ident);
        if (materialized.count(set.ident)) {
            TRYV(plan.SetRuntimeStats(set.ident, plan::RuntimeStats{set.num_rows, set.num_bytes}));
        }
    }

    TRY(auto stages, plan::PlanNext(plan, cfg));
    dandelion::DandelionComposition comp;
    if (plan.Done()) {
        const std::string name = plan.name + "_r" + std::to_string(stages->aqe_round);
        TRY(comp, dandelion::WriteComposition(name, *stages, cfg, nullptr, std::move(held_sets)));
    } else {
        TRY(comp, dandelion::WriteComposition(*stages, plan, cfg, std::move(held_sets), nullptr));
    }

    for (size_t i = 0; i < comp.in_sets.size(); i++) {
        // Every set is created, even an empty one: the composition matches its inputs by position.
        TRY(const size_t set_idx, abi::AddPlanInputSet());
        if (set_idx != i) {
            return Error("Plan input set " + std::to_string(i) + " was created at index " + std::to_string(set_idx) +
                         ".", ErrorKind::RuntimeError);
        }
        for (const auto &item : comp.in_sets[i]) {
            TRYV(abi::AddPlanInput(set_idx, item.identifier, Copy(item.data.data(), item.data.size()), item.key));
        }
    }
    return abi::SetPlan(comp.dsl);
}

} // namespace plume::fn
