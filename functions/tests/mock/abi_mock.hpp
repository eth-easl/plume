#pragma once

#include "plume/abi/abi.hpp"
#include "plume/common/buffer.hpp"

#include <cstddef>
#include <cstring>
#include <string>
#include <vector>

namespace plume::mock {

// One captured abi::AddOutput call.
struct Output {
    std::string ident;
    size_t set_idx = 0;
    size_t key = 0;
    DataBuffer buffer;
    uint64_t rows = kUndefinedRows;
};

// Clear all input/output state (call at the start of each test case).
void Reset();

// Populate the input set the function reads via abi::GetInputSet(set_idx).
// The buffer-only overload tags items with ident="" and key=0.
void SetInput(size_t set_idx, std::vector<DataBuffer> buffers);
void SetInput(size_t set_idx, std::vector<abi::InputItem> items);
void AddInput(size_t set_idx, DataBuffer buffer, std::string ident = std::string(), size_t key = 0);

// The metadata a metafunction reads via abi::GetSetMetadataInputs.
void SetMetadataInputs(std::vector<abi::SetMetadata> sets);
// The composition a metafunction set via abi::SetPlan (empty if none).
const std::string &Plan();
// The plan input sets a metafunction created via abi::AddPlanInputSet, in creation order, with the
// items it added via abi::AddPlanInput.
const std::vector<std::vector<Output>> &PlanInputs();

// Inspect what the function wrote via abi::AddOutput.
const std::vector<Output> &Outputs();
std::vector<const Output *> OutputsForSet(size_t set_idx);

// Convenience: make an owning DataBuffer holding a copy of `size` bytes at `data`.
inline DataBuffer MakeBuffer(const void *data, size_t size) {
    DataBuffer buf(size);
    if (size > 0) {
        std::memcpy(buf.mutable_data(), data, size);
    }
    return buf;
}

} // namespace plume::mock
