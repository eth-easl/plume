#pragma once

#include "plume/common/result.hpp"
#include "plume/common/types.hpp"
#include "plume/execution/bloom_filter.hpp"
#include "plume/execution/operator.hpp"
#include "plume/expression/expression.hpp"

#include "duckdb/common/types/selection_vector.hpp"
#include "duckdb/common/types/value.hpp"
#include "duckdb/common/types/vector.hpp"

#include <cstdint>
#include <memory>
#include <optional>
#include <string>
#include <variant>
#include <vector>

namespace duckdb {
class Serializer;
class Deserializer;
} // namespace duckdb

namespace plume::exec {

// Runtime filter over a join's build-side key column.
struct DynamicFilter {
    // Overall key range [min, max]. !has_bounds -> the build side has no non-NULL key at all.
    bool has_bounds = false;
    duckdb::Value min;
    duckdb::Value max;
    // The exact distinct keys, typed as the build template's key_type.
    bool has_values = false;
    std::vector<duckdb::Value> values;
    uint32_t max_values = 0;
    // Bloom filter over the key hashes (duckdb::Hash of the key cast to the build template's
    // key_type). Empty() -> not built.
    uint64_t bloom_bits = 0;
    BloomFilter bloom;

    // Widens the key range to also cover [min, max].
    void MergeBounds(const duckdb::Value &min, const duckdb::Value &max);
    // Moves the exact keys into a newly allocated Bloom filter, or drops them if there is no
    // Bloom filter configured.
    void ConvertToBloom();
    // Merges the filter of another build instance of the same template.
    void Merge(const DynamicFilter &other);

    void Serialize(duckdb::Serializer &s) const;
    static DynamicFilter Deserialize(duckdb::Deserializer &d);
};

// Evaluates a DynamicFilter row by row on the probe-side scan.
class DynamicFilterProbe {
public:
    static constexpr uint64_t kWarmupRows = 8 * STANDARD_VECTOR_SIZE;
    static constexpr double kMaxPassRate = 0.9;

    // Returns nullptr if the filter can't reject anything for it (no bounds, or keys of a different
    // type than the build side's).
    static Result<std::unique_ptr<DynamicFilterProbe>> Create(DynamicFilter filter, const duckdb::LogicalType &key_type);
    virtual ~DynamicFilterProbe() = default;

    bool Active() const { return active_; }

    // Narrows the selection vector `sel` (of size `count`) of the vector `keys` (of size `size`) to
    // the rows whose key may find a join partner. Returns the number of remaining rows.
    duckdb::idx_t Select(duckdb::Vector &keys, duckdb::idx_t size, duckdb::SelectionVector &sel, duckdb::idx_t count);

    // Evaluates the filter once on each of the `size` entries of the flat vector `dictionary`;
    // Select() then looks up keys given as a DICTIONARY_VECTOR over it instead of checking each
    // row. Returns the number of entries that pass. nullptr forgets the dictionary, which must
    // happen before it's freed.
    duckdb::idx_t SetDictionary(const duckdb::Vector *dictionary, duckdb::idx_t size);

protected:
    virtual duckdb::idx_t SelectRows(duckdb::Vector &keys, duckdb::idx_t size, duckdb::SelectionVector &sel,
                                     duckdb::idx_t count) = 0;

private:
    duckdb::idx_t SelectDictionaryRows(duckdb::Vector &keys, duckdb::SelectionVector &sel, duckdb::idx_t count);

    bool active_ = true;
    uint64_t rows_checked_ = 0;
    uint64_t rows_passed_ = 0;
    // The current dictionary (identified by its data) and which of its entries pass.
    const void *dict_data_ = nullptr;
    std::vector<uint8_t> dict_pass_;
};

// Range predicate over the filter's key range. Returns a nullopt if it has no bounds.
std::optional<expr::ExprNode> BuildRangeFilter(uint32_t column, const ColumnType &type,
                                               const DynamicFilter &filter);

// The ident of the items carrying the filter with id `filter_id`.
std::string DynamicFilterIdent(uint32_t filter_id);
// The filter id of an item ident written by DynamicFilterIdent, nullopt for any other ident.
Result<uint32_t> ParseDynamicFilterIdent(const std::string &ident);

struct DynamicFilterBuildTemplate : OperatorTemplate {
    // Plan-wide id of the filter, identifying its items to consumers.
    uint32_t filter_id = 0;
    // The column over which a dynamic filter is built.
    uint32_t column = 0;
    // Type the keys are cast to before they're collected/hashed.
    ColumnType key_type;
    // Upper limit on the exact distinct key set (0 -> no exact set).
    uint32_t max_values = 0;
    // Bloom filter size in bits (0 -> no Bloom filter).
    uint64_t bloom_bits = 0;

    DynamicFilterBuildTemplate() : OperatorTemplate(OpType::DYNAMIC_FILTER_BUILD) {}
    DynamicFilterBuildTemplate(uint32_t column, ColumnType key_type, uint32_t max_values = 0, uint64_t bloom_bits = 0,
                               uint32_t filter_id = 0)
        : OperatorTemplate(OpType::DYNAMIC_FILTER_BUILD), filter_id(filter_id), column(column), key_type(key_type),
          max_values(max_values), bloom_bits(bloom_bits) {}

    bool Equals(const OperatorTemplate &other) const override;
    void Serialize(duckdb::Serializer &s) const override;
    std::string ToString(const Schema *s = nullptr) const override;
};

class KeyCollector;

// Operator to build a dynamic filter.
class DynamicFilterBuildOperator : public Operator {
public:
    DynamicFilterBuildOperator(const DynamicFilterBuildTemplate &templ, std::unique_ptr<KeyCollector> collector,
                               duckdb::vector<duckdb::LogicalType> output_types);
    ~DynamicFilterBuildOperator() override;

    Result<void> Push(std::unique_ptr<duckdb::DataChunk> chunk) override;
    Result<void> Finish() override;

    // The collected filter. Ends the collection if Finish() wasn't called yet.
    const DynamicFilter &Filter();

    uint32_t FilterId() const { return filter_id_; }

private:
    void EndCollection();

    uint32_t filter_id_;
    uint32_t column_;
    duckdb::LogicalType key_type_;
    std::variant<std::unique_ptr<KeyCollector>, DynamicFilter> state_;
};

Result<std::unique_ptr<Operator>> BuildDynamicFilterBuildTemplate(std::shared_ptr<DynamicFilterBuildTemplate> templ,
                                                                  duckdb::vector<duckdb::LogicalType> col_types);

} // namespace plume::exec
