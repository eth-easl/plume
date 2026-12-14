#pragma once

#include "plume/csv/csv.hpp"
#include "plume/execution/operator.hpp"
#include "plume/expression/expression.hpp"

#include <cstdint>
#include <vector>

namespace duckdb {
class Serializer;
class Deserializer;
} // namespace duckdb

namespace plume::exec {

// How a stage partitions its output rows for downstream data parallelism.
struct OutputSplit {
    std::vector<uint32_t> key_columns; // column indices in the output schema
    uint32_t partitions = 1;           // N

    void Serialize(duckdb::Serializer &s) const;
    static OutputSplit Deserialize(duckdb::Deserializer &d);
};

// How a stage materializes its output.
enum class OutputFormat : uint8_t {
    PLUME_BLOCKS = 0, // (default) serialized Plume block format
    CSV = 1,
    PARQUET = 2
};

struct OutputConfig {
    OutputFormat format = OutputFormat::PLUME_BLOCKS;
    csv::CSVOptions csv;            // CSV only
    int32_t parquet_codec = 0;      // PARQUET only (0 = UNCOMPRESSED)
    bool dictionary_blocks = false; // BLOCKS only: allow dictionary encoded blocks

    void Serialize(duckdb::Serializer &s) const;
    static OutputConfig Deserialize(duckdb::Deserializer &d);
};

struct DynamicFilterProbeSpec {
    uint32_t filter_id = 0;
    uint32_t column = 0;

    bool operator==(const DynamicFilterProbeSpec &o) const { return filter_id == o.filter_id && column == o.column; }
    void Serialize(duckdb::Serializer &s) const;
    static DynamicFilterProbeSpec Deserialize(duckdb::Deserializer &d);
};

struct PipelineTemplate {
    Schema input_schema;
    std::vector<std::shared_ptr<OperatorTemplate>> operators;
    OutputSplit output_split;
    OutputConfig output_config;
    std::vector<DynamicFilterProbeSpec> dynamic_filter_probes;

    void Serialize(duckdb::Serializer &s) const;
    static PipelineTemplate Deserialize(duckdb::Deserializer &d);
};

} // namespace plume::exec

namespace plume {

std::vector<uint8_t> SerializePipeline(const exec::PipelineTemplate &pipeline);
Result<exec::PipelineTemplate> DeserializePipeline(const uint8_t *data, size_t size);

inline Result<exec::PipelineTemplate> DeserializePipeline(const std::vector<uint8_t> &bytes) {
    return DeserializePipeline(bytes.data(), bytes.size());
}

} // namespace plume
