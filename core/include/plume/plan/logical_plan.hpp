#pragma once

#include "plume/common/result.hpp"
#include "plume/common/types.hpp"
#include "plume/execution/operator.hpp"
#include "plume/execution/operators/join.hpp"
#include "plume/expression/expression.hpp"
#include "plume/plan/source_descriptor.hpp"

#include <cstdint>
#include <deque>
#include <memory>
#include <optional>
#include <string>
#include <unordered_map>
#include <variant>
#include <vector>

namespace duckdb {
class Serializer;
class Deserializer;
} // namespace duckdb

namespace plume::catalog {
struct DataSource;
} // namespace plume::catalog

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
    MATERIALIZED, // the output of a subplan an earlier planning round executed
    EXCHANGE,     // only in a planning round's physical graph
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
    // Unique within the plan (set by `AddScan`).
    uint32_t id = 0;
    std::shared_ptr<const SourceDescriptor> source;
    // The catalog's source, on the client only (not serialized).
    std::shared_ptr<catalog::DataSource> data_source;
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

// Exact statistics of an already executed stage.
struct RuntimeStats {
    uint64_t rows = kUndefinedRows;
    uint64_t bytes = kUndefinedBytes;
};

// A stage that has already been executed.
struct MaterializedInput {
    // The Dandelion set holding the rows.
    std::string set_ident;
    // Hash partitioning of the set by `keys` (columns of the node) into `partitions` parts.
    std::vector<ColumnId> keys;
    uint32_t partitions = 1;
    // Known once the round writing the set has run.
    std::optional<RuntimeStats> stats;
    // The rows the estimates of the set's readers assume: its estimate when it was stored, until
    // `RescaleEstimates` corrects the readers by the measured rows. Unset: learn nothing from them.
    std::optional<uint64_t> assumed_rows;
};

using SharedOpTempl = std::shared_ptr<exec::OperatorTemplate>;

// A node in the `LogicalPlan` representing an operator or exchange.
struct Node {
    NodeKind kind = NodeKind::PROJECTION;
    std::vector<NodeId> inputs;
    std::vector<OutputColumn> columns;
    std::optional<uint64_t> estimated_rows;
    std::variant<std::monostate, SharedOpTempl, std::shared_ptr<ScanSource>, Exchange, MaterializedInput> data;

    bool HasOp() const { return std::holds_alternative<SharedOpTempl>(data); }
    const SharedOpTempl &OpPtr() const { return std::get<SharedOpTempl>(data); }
    template <class T = exec::OperatorTemplate>
    const T &Op() const {
        return static_cast<const T &>(*OpPtr());
    }

    const std::shared_ptr<ScanSource> &ScanPtr() const { return std::get<std::shared_ptr<ScanSource>>(data); }
    const ScanSource &AsScan() const { return *ScanPtr(); }
    const Exchange &AsExchange() const { return std::get<Exchange>(data); }
    const MaterializedInput &AsMaterialized() const { return std::get<MaterializedInput>(data); }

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
    // The query's name, which names its compositions.
    std::string name;
    uint32_t aqe_round = 0;
    std::vector<DynamicFilter> dynamic_filters;
    // How the root's output has to be split, if a plan reading it relies on that.
    std::optional<Exchange> root_split;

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

    void SetRoot(NodeId node);
    void SetInput(NodeId node, size_t in_idx, NodeId new_input);
    void SetEstimatedRows(NodeId node, std::optional<uint64_t> rows);

    // Redirects every use of `old_node` to `new_node`.
    void ReplaceNode(NodeId old_node, NodeId new_node);

    // Makes `node` compute what `with` computes (same inputs, operator and columns).
    void Overwrite(NodeId node, NodeId with);

    // Replaces `node`'s subplan by its stored output, keeping its columns.
    void Materialize(NodeId node, MaterializedInput input);

    // Sets the stats of the materialized set `set_name`.
    Result<void> SetRuntimeStats(const std::string &set_name, RuntimeStats stats);

    // The nodes reachable from the root, every node after its inputs.
    const std::vector<NodeId> &TopologicalOrder() const;

    // Per node: the reachable nodes reading it, once per input edge.
    const std::vector<std::vector<NodeId>> &Consumers() const;

    // Whether `node` is a projection passing its input's columns on in order (ids may differ).
    bool IsRename(NodeId node) const;

    // Whether `node` is a stored set or a rename of one: a rename folds into its reader's exchange.
    bool IsStored(NodeId node) const;

    std::optional<ColumnSource> TraceStep(NodeId node, ColumnId column) const;
    // The scan column `column` of `node` is read from, if it reaches a scan unchanged.
    std::optional<ScanColumn> TraceToScan(NodeId node, ColumnId column) const;

    ColumnId NewColumn() { return next_column_++; }
    bool Done() const { return root < nodes_.size() && nodes_[root].kind == NodeKind::MATERIALIZED; }

    const Node &operator[](NodeId id) const { return nodes_[id]; }
    size_t size() const { return nodes_.size(); }

    std::string ToString() const;

    // Writes the nodes reachable from the root (renumbered), without the dynamic filters and the
    // scans' catalog sources.
    void Serialize(duckdb::Serializer &s) const;
    static LogicalPlan Deserialize(duckdb::Deserializer &d);

private:
    // Adds a node whose column ids are known to be unique.
    NodeId Insert(Node node);
    void Invalidate() { version_++; }
    void ValidateCaches() const;

    std::deque<Node> nodes_;
    ColumnId next_column_ = 0;
    uint32_t next_scan_ = 0;

    uint64_t version_ = 0;
    mutable uint64_t cache_version_ = UINT64_MAX;
    mutable std::vector<NodeId> topological_order_;
    mutable std::vector<std::vector<NodeId>> consumers_;
    mutable std::unordered_map<uint64_t, std::optional<ScanColumn>> scan_columns_;
};

} // namespace plume::plan
