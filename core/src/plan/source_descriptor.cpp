#include "plume/plan/source_descriptor.hpp"

#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/serializer.hpp"

namespace plume::plan {

namespace {

template <class T>
void WriteVector(duckdb::Serializer &s, duckdb::field_id_t id, const char *name, const std::vector<T> &v) {
    s.WriteList(id, name, v.size(), [&](duckdb::Serializer::List &list, duckdb::idx_t i) { list.WriteElement(v[i]); });
}

template <class T>
std::vector<T> ReadVector(duckdb::Deserializer &d, duckdb::field_id_t id, const char *name) {
    std::vector<T> v;
    d.ReadList(id, name, [&](duckdb::Deserializer::List &list, duckdb::idx_t) { v.push_back(list.ReadElement<T>()); });
    return v;
}

// Optionals are written as a presence list and a value list.
template <class T>
void WriteOptionals(duckdb::Serializer &s, duckdb::field_id_t id, const char *name,
        const std::vector<std::optional<T>> &v) {
    std::vector<bool> has;
    std::vector<T> values;
    for (const auto &x : v) {
        has.push_back(x.has_value());
        values.push_back(x.value_or(T{}));
    }
    s.WriteObject(id, name, [&](duckdb::Serializer &os) {
        os.WriteList(100, "has", has.size(),
                     [&](duckdb::Serializer::List &list, duckdb::idx_t i) { list.WriteElement<bool>(has[i]); });
        WriteVector(os, 101, "values", values);
    });
}

template <class T>
std::vector<std::optional<T>> ReadOptionals(duckdb::Deserializer &d, duckdb::field_id_t id, const char *name) {
    std::vector<std::optional<T>> v;
    d.ReadObject(id, name, [&](duckdb::Deserializer &od) {
        const auto has = ReadVector<bool>(od, 100, "has");
        const auto values = ReadVector<T>(od, 101, "values");
        for (size_t i = 0; i < has.size() && i < values.size(); i++) {
            v.push_back(has[i] ? std::optional<T>(values[i]) : std::nullopt);
        }
    });
    return v;
}

} // namespace

void SourceDescriptor::Serialize(duckdb::Serializer &s) const {
    s.WriteProperty(100, "type", static_cast<uint8_t>(type));
    s.WriteProperty(101, "name", name);
    WriteVector(s, 102, "paths", paths);
    s.WriteProperty(103, "schema", schema);
    s.WriteProperty(104, "cardinality", cardinality);
    WriteOptionals(s, 105, "distinct_counts", distinct_counts);
    WriteVector(s, 106, "file_row_groups", file_row_groups);
    WriteOptionals(s, 107, "row_group_coverage", row_group_coverage);
    WriteVector(s, 108, "file_sizes", file_sizes);
    s.WriteProperty(109, "csv_options", csv_options);
}

SourceDescriptor SourceDescriptor::Deserialize(duckdb::Deserializer &d) {
    SourceDescriptor src;
    src.type = static_cast<SourceType>(d.ReadProperty<uint8_t>(100, "type"));
    src.name = d.ReadProperty<std::string>(101, "name");
    src.paths = ReadVector<std::string>(d, 102, "paths");
    src.schema = d.ReadProperty<Schema>(103, "schema");
    src.cardinality = d.ReadProperty<uint64_t>(104, "cardinality");
    src.distinct_counts = ReadOptionals<uint64_t>(d, 105, "distinct_counts");
    src.file_row_groups = ReadVector<uint64_t>(d, 106, "file_row_groups");
    src.row_group_coverage = ReadOptionals<double>(d, 107, "row_group_coverage");
    src.file_sizes = ReadVector<uint64_t>(d, 108, "file_sizes");
    src.csv_options = d.ReadProperty<csv::CSVOptions>(109, "csv_options");
    return src;
}

const char *SourceTypeName(SourceType type) {
    switch (type) {
    case SourceType::LOCAL_TABLE:    return "LOCAL_TABLE";
    case SourceType::REMOTE_PARQUET: return "PARQUET";
    case SourceType::REMOTE_CSV:     return "CSV";
    }
    return "?";
}

} // namespace plume::plan
