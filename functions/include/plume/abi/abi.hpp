#pragma once

#include "plume/common/buffer.hpp"
#include "plume/common/result.hpp"
#include "plume/common/types.hpp"

#include <cstddef>
#include <cstdint>
#include <optional>
#include <string>
#include <vector>

namespace plume::abi {

// An input buffer with an identifier and key.
struct InputItem {
    DataBuffer buffer;
    std::string ident;
    size_t key = 0;
};

// Metadata of a data input of a metafunction application, as its planner receives it.
struct SetMetadata {
    std::string ident;
    size_t num_items;
    uint64_t num_bytes = kUndefinedBytes;
    uint64_t num_rows = kUndefinedRows;
};

Result<std::vector<InputItem>> GetInputSet(size_t set_idx);
Result<std::vector<InputItem>> GetInputSetWithSize(size_t set_idx, size_t expected_size);
Result<InputItem> GetInputSingleton(size_t set_idx);
Result<InputItem> GetInputItem(size_t set_idx, size_t item_idx);

std::optional<std::vector<InputItem>> GetOptionalInputSet(size_t set_idx);
Result<std::optional<InputItem>> GetOptionalInputSingleton(size_t set_idx);

void AddOutput(const std::string &ident, size_t set_idx, DataBuffer buffer, size_t key = 0,
               uint64_t rows = kUndefinedRows);

//===----------------------------------------------------------------------===//
// Metafunction planner
//===----------------------------------------------------------------------===//

// The data inputs of the metafunction application, in application order (empty if the function
// does not run as a planner).
Result<std::vector<SetMetadata>> GetSetMetadataInputs();

// Sets the composition to run in place of the metafunction application. Can only be set once.
// Its input sets are the data inputs of the application, followed by the plan input sets.
Result<void> SetPlan(const std::string &composition);

// Creates a new, empty plan input set and returns its index among the plan input sets (counting
// from 0 in creation order).
Result<size_t> AddPlanInputSet();

// Adds an item to the plan input set `set_idx`.
Result<void> AddPlanInput(size_t set_idx, const std::string &ident, DataBuffer buffer, size_t key = 0);

} // namespace plume::abi
