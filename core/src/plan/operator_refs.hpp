#pragma once

#include "plume/common/result.hpp"
#include "plume/execution/operator.hpp"

#include <cstdint>
#include <functional>
#include <memory>

namespace plume::plan {

using ReferenceMap = std::function<Result<uint32_t>(uint32_t)>;

// Maps every column reference of `op` in place.
// A join maps its left keys with `left`, its right keys with `right` and its residual with 
// `combined`. All others only use `left`.
Result<void> MapReferences(exec::OperatorTemplate &op,
    const ReferenceMap &left, const ReferenceMap &right = {}, const ReferenceMap &combined = {});

// Copies the template then performs the reference mapping (see `MapReferences`).
Result<std::shared_ptr<exec::OperatorTemplate>> MappedCopy(const exec::OperatorTemplate &op,
    const ReferenceMap &left, const ReferenceMap &right = {}, const ReferenceMap &combined = {});

} // namespace plume::plan
