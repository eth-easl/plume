#pragma once

#include "plume/common/types.hpp"
#include "plume/csv/csv.hpp"

#include <cstdint>
#include <optional>
#include <string>
#include <vector>

namespace duckdb {
class Serializer;
class Deserializer;
} // namespace duckdb

namespace plume::plan {

enum class SourceType : uint8_t {
    LOCAL_TABLE,
    REMOTE_PARQUET,
    REMOTE_CSV,
};

// What planning knows about a data source, serializable so later rounds plan without the catalog.
struct SourceDescriptor {
    SourceType type = SourceType::LOCAL_TABLE;
    std::string name;
    std::vector<std::string> paths;
    // The source's own (file) schema.
    Schema schema;
    uint64_t cardinality = 0;
    // Per file column.
    std::vector<std::optional<uint64_t>> distinct_counts;

    // REMOTE_PARQUET: the row groups of every file.
    std::vector<uint64_t> file_row_groups;
    // REMOTE_PARQUET, per file column: the mean share of the column's range a row group spans.
    std::vector<std::optional<double>> row_group_coverage;

    // REMOTE_CSV
    std::vector<uint64_t> file_sizes;
    csv::CSVOptions csv_options;

    bool IsRemote() const { return type != SourceType::LOCAL_TABLE; }

    void Serialize(duckdb::Serializer &s) const;
    static SourceDescriptor Deserialize(duckdb::Deserializer &d);
};

const char *SourceTypeName(SourceType type);

} // namespace plume::plan
