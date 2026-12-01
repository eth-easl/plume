#pragma once

#include "plume/catalog/catalog.hpp"
#include "plume/common/result.hpp"
#include "plume/common/types.hpp"
#include "plume/execution/operator.hpp"
#include "plume/execution/operators/join.hpp"
#include "plume/expression/expression.hpp"

#include <cstdint>
#include <deque>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <vector>

namespace plume::plan {

using NodeId = uint32_t;
using ColumnId = uint32_t;

enum class NodeKind : uint8_t {
    SCAN,
    FILTER,
    PROJECTION,
    AGGREGATE,
    JOIN,
    WINDOW,
    EXPAND,
    SORT,
    TOP_N,
    LIMIT,
    UNION,
    EXCHANGE, // only in a planning round's physical graph
};

const char *NodeKindName(NodeKind kind);

// Whether a join's output holds its left (probe) or right (build) columns.
bool HasLeftColumns(exec::JoinKind kind);
bool HasRightColumns(exec::JoinKind kind);

struct OutputColumn {
    ColumnId id;
    Column info;
};

struct ScanSource {
    std::shared_ptr<catalog::DataSource> source;
    // The file column of every output column (nullptr => all file columns).
    std::shared_ptr<std::vector<uint32_t>> projection;
    // Filter over file columns, used for pruning.
    std::shared_ptr<expr::ExprNode> pushed_filter;
};

// Redistributes rows either by hashing over `keys` into `partitions` parts, or gathering if 
// partitions <= 1.
struct Exchange {
    std::vector<ColumnId> keys;
    uint32_t partitions = 1;
};

// A node in the `LogicalPlan` representing an operator or exchange.
struct Node {
    NodeKind kind = NodeKind::PROJECTION;
    std::vector<NodeId> inputs;
    std::vector<OutputColumn> columns;
    std::optional<uint64_t> estimated_rows;
    std::shared_ptr<exec::OperatorTemplate> op; // nullptr for SCAN, UNION and EXCHANGE
    std::shared_ptr<ScanSource> scan;           // SCAN only
    Exchange exchange;                          // EXCHANGE only

    template <class T>
    const T &Op() const {
        return static_cast<const T &>(*op);
    }
    Schema OutputSchema() const;
    std::vector<ColumnId> ColumnIds() const;
    std::optional<uint32_t> PositionOf(ColumnId id) const;
    bool Outputs(ColumnId id) const { return positions_.count(id) > 0; }

private:
    friend class LogicalPlan;
    std::unordered_map<ColumnId, uint32_t> positions_;
};

// A dynamic filter where the keys of `build_column` filter the rows of the scan `target`.
struct DynamicFilter {
    NodeId build;
    ColumnId build_column;
    NodeId target;
    ColumnId target_column;
    uint32_t target_file_column;
    ColumnType key_type; // type keys are cast to before collecting/hashing
    uint32_t max_values; // exact key set limit (0 => none)
    uint64_t bloom_bits; // Bloom filter size (0 => none)
    bool prune;          // pq_prepare also prunes row groups and pages with it
};

// Where a column comes from one step down.
struct ColumnSource {
    size_t input;
    ColumnId column;
};

struct ScanColumn {
    NodeId scan;
    uint32_t scan_column; // position in the scan's output
    uint32_t file_column;
};

// A DAG of operators over plan-wide column ids.
// A column id always references the same column (though that column can have multiple ids and does
// not necessarily always have the same rows).
class LogicalPlan {
public:
    NodeId root = 0;
    std::vector<DynamicFilter> dynamic_filters;

public:
    // Adds a node whose operator already references ColumnIds.
    Result<NodeId> AddNode(Node node);

    // Construction from positional operators (references are column positions of the input).
    NodeId AddScan(std::shared_ptr<ScanSource> scan, const Schema &schema);
    Result<NodeId> AddOperator(NodeId input, std::shared_ptr<exec::OperatorTemplate> op, const Schema &schema);
    Result<NodeId> AddJoin(NodeId left, NodeId right, std::shared_ptr<exec::JoinTemplate> op);
    NodeId AddUnion(const std::vector<NodeId> &inputs, const Schema &schema);
    
    // A projection passing every column of `input` on under a new id.
    NodeId AddRename(NodeId input);

    void SetInput(NodeId node, size_t in_idx, NodeId new_input);
    void SetEstimatedRows(NodeId node, std::optional<uint64_t> rows);

    // Redirects every use of `old_node` to `new_node`.
    void ReplaceNode(NodeId old_node, NodeId new_node);

    // The nodes reachable from the root, every node after its inputs.
    const std::vector<NodeId> &TopologicalOrder() const;

    // Per node: the reachable nodes reading it, once per input edge.
    const std::vector<std::vector<NodeId>> &Consumers() const;

    // Whether `node` is a projection passing its input's columns on in order (ids may differ).
    bool IsRename(NodeId node) const;

    std::optional<ColumnSource> TraceStep(NodeId node, ColumnId column) const;
    // The scan column `column` of `node` is read from, if it reaches a scan unchanged.
    std::optional<ScanColumn> TraceToScan(NodeId node, ColumnId column) const;

    ColumnId NewColumn() { return next_column_++; }

    const Node &operator[](NodeId id) const { return nodes_[id]; }
    size_t size() const { return nodes_.size(); }

    std::string ToString() const;

private:
    // Adds a node whose column ids are known to be unique.
    NodeId Insert(Node node);
    void Invalidate() { version_++; }
    void ValidateCaches() const;

    std::deque<Node> nodes_;
    ColumnId next_column_ = 0;

    uint64_t version_ = 0;
    mutable uint64_t cache_version_ = UINT64_MAX;
    mutable std::vector<NodeId> topological_order_;
    mutable std::vector<std::vector<NodeId>> consumers_;
    mutable std::unordered_map<uint64_t, std::optional<ScanColumn>> scan_columns_;
};

} // namespace plume::plan
