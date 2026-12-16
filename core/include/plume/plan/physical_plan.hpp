#pragma once

#include "plume/common/types.hpp"
#include "plume/execution/pipeline.hpp"
#include "plume/plan/logical_plan.hpp"

#include <cstdint>
#include <memory>
#include <ostream>
#include <string>
#include <vector>

namespace plume::plan {

enum class StageType {
    COMMON,
    JOIN,
    LEAF,
    UNION,        // concatenates the outputs of all its input stages
    MATERIALIZED, // the stored output of an earlier planning round (runs nothing)
};

const char *StageTypeName(StageType s);

// A dynamic filter a stage consumes.
struct DynamicFilterInput {
    // Id of the filter (the build template's filter_id).
    uint32_t filter_id;
    // Index of the stage producing the filter.
    uint32_t source_stage;
    // The key column in the scan schema (pq_stage probe).
    uint32_t scan_column;
    // The key column in the file schema (pq_prepare pruning / page selection).
    uint32_t file_column;
    // Whether pq_prepare waits for this filter to prune row groups and pages before fetching.
    bool prune = false;
};

struct Stage {
    Stage(StageType type, size_t idx) : type(type), idx(idx) {}
    virtual ~Stage() = default;

    // The type of the stage.
    StageType type;
    // Index in the physical plan.
    size_t idx;

    // Upstream stage indices (empty for leaf stages).
    std::vector<size_t> input_stages;

    // The pipeline this stage runs.
    exec::PipelineTemplate pipeline;
    // The output schema of this stage.
    Schema output_schema;

    // Ids of the dynamic filters this stage emits (one per DynamicFilterBuildTemplate).
    std::vector<uint32_t> dynamic_filter_outputs;
    // The dynamic filters this stage consumes.
    std::vector<DynamicFilterInput> dynamic_filter_inputs;

    const bool LeadsWithJoin() const { return type == StageType::JOIN; }
    const bool IsLeaf() const { return type == StageType::LEAF; }
    bool IsUnion() const { return type == StageType::UNION; }
    bool IsMaterialized() const { return type == StageType::MATERIALIZED; }
    bool ProducesDynFilter() const { return !dynamic_filter_outputs.empty(); }
    bool ConsumesDynFilter() const { return !dynamic_filter_inputs.empty(); }

    bool PrunesByDynFilter() const;
    bool RunsOnEmptyInput(size_t input) const;
    std::vector<uint32_t> DynFilterSourceStages(bool prune_only = false) const;

    virtual void Print(std::ostream &out, const std::string &prefix) const;
    virtual std::string ToString(const std::string &prefix) const;
};

struct LeafStage : Stage {
    LeafStage(size_t idx) : Stage(StageType::LEAF, idx) {}

    // The scan of the logical plan it reads.
    std::shared_ptr<const ScanSource> scan;
    // How many partitions to parallelize the source parsing over.
    uint32_t source_splits = 1;

    void Print(std::ostream &out, const std::string &prefix) const override;
    std::string ToString(const std::string &prefix) const override;
};

struct MaterializedStage : Stage {
    MaterializedStage(size_t idx, std::string set_name)
        : Stage(StageType::MATERIALIZED, idx), set_name(std::move(set_name)) {}

    // The set an earlier round's stage wrote.
    std::string set_name;
};

struct PhysicalPlan {
    std::vector<std::unique_ptr<Stage>> stages;
    Schema output_schema;
    size_t root_idx = 0;

    uint32_t aqe_round = 0;
    std::vector<size_t> output_stages;

    std::string OutputName(size_t stage) const;
    std::string ToString() const;
};

} // namespace plume::plan
