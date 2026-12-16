#pragma once

#include "plume/plan/logical_plan.hpp"

#include <cstdint>
#include <optional>
#include <unordered_map>
#include <vector>

namespace plume::plan::transfer {

// A scan plus its single-input chain up to the first join (or fork).
struct Relation {
    uint32_t id;
    // The scan filters are applied at.
    NodeId scan;
    // The chain top filters are built at.
    NodeId top;
    // Estimated rows at `top` before any transfer (infinity: unknown).
    double card;
    // Whether filters may be applied at the scan.
    bool filterable;
};

struct RelationColumn {
    uint32_t relation;
    ColumnId column; // a column of the relation's top

    bool operator==(const RelationColumn &o) const { return relation == o.relation && column == o.column; }
    bool operator<(const RelationColumn &o) const {
        return relation != o.relation ? relation < o.relation : column < o.column;
    }
};

class RelationSet {
public:
    // Discovers one relation per chain of every scan reachable from the root.
    static RelationSet Discover(const LogicalPlan &plan);

    size_t size() const { return relations_.size(); }
    const Relation &operator[](uint32_t id) const { return relations_[id]; }
    const std::vector<Relation> &All() const { return relations_; }

    std::optional<uint32_t> FindByTop(NodeId top) const;
    std::optional<ScanColumn> ScanColumnOf(RelationColumn col) const;
    // The first column of the relation's top read from the same scan column.
    RelationColumn Canonical(RelationColumn col) const;

private:
    const LogicalPlan *plan_ = nullptr;
    std::vector<Relation> relations_;
    std::unordered_map<NodeId, uint32_t> by_top_;
};

} // namespace plume::plan::transfer
