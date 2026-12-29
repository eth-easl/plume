#include "plume/plan/logical_plan.hpp"

#include "operator_refs.hpp"

#include "plume/execution/operators/aggregate.hpp"
#include "plume/execution/operators/expand.hpp"
#include "plume/execution/operators/projection.hpp"
#include "plume/execution/operators/window.hpp"

#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/serializer.hpp"

#include <sstream>
#include <unordered_set>

namespace plume::plan {

namespace {

Result<NodeKind> KindOf(exec::OpType type) {
    using exec::OpType;
    switch (type) {
    case OpType::FILTER:     return NodeKind::FILTER;
    case OpType::PROJECTION: return NodeKind::PROJECTION;
    case OpType::AGGREGATE:  return NodeKind::AGGREGATE;
    case OpType::JOIN:       return NodeKind::JOIN;
    case OpType::WINDOW:     return NodeKind::WINDOW;
    case OpType::EXPAND:     return NodeKind::EXPAND;
    case OpType::ORDER_BY:   return NodeKind::SORT;
    case OpType::TOP_N:      return NodeKind::TOP_N;
    case OpType::LIMIT:      return NodeKind::LIMIT;
    default:
        return Error("LogicalPlan: operator type has no node kind.", ErrorKind::InvalidInput);
    }
}

// Maps a position in `ids` to its id.
ReferenceMap IdsByPosition(const std::vector<ColumnId> &ids) {
    return [&ids](uint32_t pos) -> Result<uint32_t> {
        if (pos >= ids.size()) {
            return Error("LogicalPlan: column reference out of range.", ErrorKind::InvalidInput);
        }
        return ids[pos];
    };
}

uint64_t CacheKey(NodeId node, ColumnId column) {
    return (static_cast<uint64_t>(node) << 32) | column;
}

} // namespace

const char *NodeKindName(NodeKind kind) {
    switch (kind) {
    case NodeKind::SCAN:         return "SCAN";
    case NodeKind::FILTER:       return "FILTER";
    case NodeKind::PROJECTION:   return "PROJECTION";
    case NodeKind::AGGREGATE:    return "AGGREGATE";
    case NodeKind::JOIN:         return "JOIN";
    case NodeKind::WINDOW:       return "WINDOW";
    case NodeKind::EXPAND:       return "EXPAND";
    case NodeKind::SORT:         return "SORT";
    case NodeKind::TOP_N:        return "TOP_N";
    case NodeKind::LIMIT:        return "LIMIT";
    case NodeKind::UNION:        return "UNION";
    case NodeKind::MATERIALIZED: return "MATERIALIZED";
    case NodeKind::EXCHANGE:     return "EXCHANGE";
    }
    return "?";
}

bool HasLeftColumns(exec::JoinKind kind) {
    return kind != exec::JoinKind::RIGHT_SEMI && kind != exec::JoinKind::RIGHT_ANTI;
}

bool HasRightColumns(exec::JoinKind kind) {
    return kind != exec::JoinKind::SEMI && kind != exec::JoinKind::ANTI && kind != exec::JoinKind::MARK;
}

//===----------------------------------------------------------------------===//
// Node
//===----------------------------------------------------------------------===//

Schema Node::OutputSchema() const {
    Schema schema;
    schema.columns.reserve(columns.size());
    for (const auto &c : columns) {
        schema.columns.push_back(c.info);
    }
    return schema;
}

std::vector<ColumnId> Node::ColumnIds() const {
    std::vector<ColumnId> ids;
    ids.reserve(columns.size());
    for (const auto &c : columns) {
        ids.push_back(c.id);
    }
    return ids;
}

std::optional<uint32_t> Node::PositionOf(ColumnId id) const {
    auto it = positions_.find(id);
    if (it == positions_.end()) {
        return std::nullopt;
    }
    return it->second;
}

//===----------------------------------------------------------------------===//
// LogicalPlan
//===----------------------------------------------------------------------===//

Result<NodeId> LogicalPlan::AddNode(Node node) {
    std::unordered_set<ColumnId> ids;
    for (const auto &c : node.columns) {
        if (!ids.insert(c.id).second) {
            return Error("LogicalPlan: a node outputs a column id twice.", ErrorKind::InvalidInput);
        }
    }
    return Insert(std::move(node));
}

NodeId LogicalPlan::Insert(Node node) {
    node.positions_.clear();
    for (uint32_t i = 0; i < node.columns.size(); i++) {
        node.positions_.emplace(node.columns[i].id, i);
    }
    const auto id = static_cast<NodeId>(nodes_.size());
    nodes_.push_back(std::move(node));
    Invalidate();
    return id;
}

NodeId LogicalPlan::AddScan(std::shared_ptr<ScanSource> scan, const Schema &schema) {
    Node node;
    node.kind = NodeKind::SCAN;
    scan->id = next_scan_++;
    node.data = std::move(scan);
    for (const auto &col : schema.columns) {
        node.columns.push_back({NewColumn(), col});
    }
    return Insert(std::move(node));
}

Result<NodeId> LogicalPlan::AddOperator(NodeId input, std::shared_ptr<exec::OperatorTemplate> op,
                                        const Schema &schema) {
    const std::vector<ColumnId> in_ids = nodes_[input].ColumnIds();
    Node node;
    TRY(node.kind, KindOf(op->type));
    node.inputs = {input};
    TRYV(MapReferences(*op, IdsByPosition(in_ids)));

    // References now hold ids: a reference passes its column on, unless it was already passed.
    std::unordered_set<ColumnId> used;
    auto pass = [&](ColumnId id) { return used.insert(id).second ? id : NewColumn(); };
    auto pass_or_new = [&](const expr::ExprNode &e) {
        return e.kind == expr::ExprKind::REFERENCE ? pass(e.ref_index) : NewColumn();
    };

    std::vector<ColumnId> ids;
    switch (node.kind) {
    case NodeKind::FILTER:
    case NodeKind::SORT:
    case NodeKind::TOP_N:
    case NodeKind::LIMIT:
        ids = in_ids;
        break;
    case NodeKind::PROJECTION:
        for (const auto &e : static_cast<const exec::ProjectionTemplate &>(*op).projections) {
            ids.push_back(pass_or_new(e));
        }
        node.estimated_rows = nodes_[input].estimated_rows;
        break;
    case NodeKind::AGGREGATE: {
        const auto &agg = static_cast<const exec::AggregateTemplate &>(*op);
        for (const auto &g : agg.group_keys) {
            ids.push_back(pass_or_new(g));
        }
        for (size_t i = 0; i < agg.aggregates.size(); i++) {
            ids.push_back(NewColumn());
        }
        break;
    }
    case NodeKind::WINDOW:
        ids = in_ids;
        for (size_t i = 0; i < static_cast<const exec::WindowTemplate &>(*op).functions.size(); i++) {
            ids.push_back(NewColumn());
        }
        break;
    case NodeKind::EXPAND: {
        const auto &lists = static_cast<const exec::ExpandTemplate &>(*op).projections;
        for (size_t i = 0; i < lists[0].size(); i++) {
            bool same_reference = true;
            for (const auto &list : lists) {
                same_reference = same_reference && list[i].kind == expr::ExprKind::REFERENCE &&
                                 list[i].ref_index == lists[0][i].ref_index;
            }
            ids.push_back(same_reference ? pass(lists[0][i].ref_index) : NewColumn());
        }
        break;
    }
    default:
        return Error("LogicalPlan::AddOperator: unsupported operator.", ErrorKind::InvalidInput);
    }
    if (ids.size() != schema.columns.size()) {
        return Error("LogicalPlan::AddOperator: schema does not match the operator.", ErrorKind::InvalidInput);
    }
    for (size_t i = 0; i < ids.size(); i++) {
        node.columns.push_back({ids[i], schema.columns[i]});
    }
    node.data = SharedOpTempl(std::move(op));
    return AddNode(std::move(node));
}

Result<NodeId> LogicalPlan::AddJoin(NodeId left, NodeId right, std::shared_ptr<exec::JoinTemplate> op) {
    for (const auto &c : nodes_[right].columns) {
        if (nodes_[left].Outputs(c.id)) {
            right = AddRename(right);
            break;
        }
    }
    const std::vector<ColumnId> left_ids = nodes_[left].ColumnIds();
    const std::vector<ColumnId> right_ids = nodes_[right].ColumnIds();

    op->right_schema = nodes_[right].OutputSchema();
    const Schema schema = exec::JoinSchema(*op, nodes_[left].OutputSchema());

    Node node;
    node.kind = NodeKind::JOIN;
    node.inputs = {left, right};
    std::vector<ColumnId> both_ids = left_ids;
    both_ids.insert(both_ids.end(), right_ids.begin(), right_ids.end());
    TRYV(MapReferences(*op, IdsByPosition(left_ids), IdsByPosition(right_ids), IdsByPosition(both_ids)));

    std::vector<ColumnId> ids;
    if (HasLeftColumns(op->kind)) {
        ids.insert(ids.end(), left_ids.begin(), left_ids.end());
    }
    if (HasRightColumns(op->kind)) {
        ids.insert(ids.end(), right_ids.begin(), right_ids.end());
    }
    if (op->kind == exec::JoinKind::MARK) {
        ids.push_back(NewColumn());
    }
    for (size_t i = 0; i < ids.size(); i++) {
        node.columns.push_back({ids[i], schema.columns[i]});
    }
    node.data = SharedOpTempl(std::move(op));
    return AddNode(std::move(node));
}

NodeId LogicalPlan::AddUnion(const std::vector<NodeId> &inputs, const Schema &schema) {
    Node node;
    node.kind = NodeKind::UNION;
    node.inputs = inputs;
    for (const auto &col : schema.columns) {
        node.columns.push_back({NewColumn(), col});
    }
    return Insert(std::move(node));
}

NodeId LogicalPlan::AddRename(NodeId input) {
    const Node &in = nodes_[input];
    Node node;
    node.kind = NodeKind::PROJECTION;
    node.inputs = {input};
    node.estimated_rows = in.estimated_rows;
    auto proj = std::make_shared<exec::ProjectionTemplate>();
    for (const auto &c : in.columns) {
        proj->projections.push_back(expr::ExprNode::Reference(c.id, c.info.type));
        node.columns.push_back({NewColumn(), c.info});
    }
    node.data = SharedOpTempl(std::move(proj));
    return Insert(std::move(node));
}

void LogicalPlan::SetRoot(NodeId node) {
    root = node;
    Invalidate();
}

void LogicalPlan::SetInput(NodeId node, size_t in_idx, NodeId new_input) {
    nodes_[node].inputs.at(in_idx) = new_input;
    Invalidate();
}

void LogicalPlan::SetEstimatedRows(NodeId node, std::optional<uint64_t> rows) {
    nodes_[node].estimated_rows = rows;
}

void LogicalPlan::ReplaceNode(NodeId old_node, NodeId new_node) {
    for (NodeId id = 0; id < nodes_.size(); id++) {
        if (id == new_node) {
            continue;
        }
        for (auto &in : nodes_[id].inputs) {
            if (in == old_node) {
                in = new_node;
            }
        }
    }
    if (root == old_node) {
        root = new_node;
    }
    for (auto &f : dynamic_filters) {
        if (f.build == old_node) {
            f.build = new_node;
        }
    }
    Invalidate();
}

void LogicalPlan::Overwrite(NodeId node, NodeId with) {
    nodes_[node] = nodes_[with];
    Invalidate();
}

void LogicalPlan::Materialize(NodeId node, MaterializedInput input) {
    Node &n = nodes_[node];
    n.kind = NodeKind::MATERIALIZED;
    n.inputs.clear();
    if (input.stats && input.stats->rows != kUndefinedRows) {
        n.estimated_rows = input.stats->rows;
    }
    n.data = std::move(input);
    Invalidate();
}

Result<void> LogicalPlan::SetRuntimeStats(const std::string &set_name, RuntimeStats stats) {
    for (Node &n : nodes_) {
        if (n.kind == NodeKind::MATERIALIZED && n.AsMaterialized().set_ident == set_name) {
            std::get<MaterializedInput>(n.data).stats = stats;
            if (stats.rows != kUndefinedRows) {
                n.estimated_rows = stats.rows;
            }
            Invalidate();
            return Ok();
        }
    }
    return Error("LogicalPlan: no materialized set named '" + set_name + "'.", ErrorKind::InvalidInput);
}

const std::vector<NodeId> &LogicalPlan::TopologicalOrder() const {
    ValidateCaches();
    return topological_order_;
}

const std::vector<std::vector<NodeId>> &LogicalPlan::Consumers() const {
    ValidateCaches();
    return consumers_;
}

bool LogicalPlan::IsRename(NodeId node) const {
    const Node &n = nodes_[node];
    if (n.kind != NodeKind::PROJECTION) {
        return false;
    }
    const Node &in = nodes_[n.inputs[0]];
    const auto &projections = n.Op<exec::ProjectionTemplate>().projections;
    if (projections.size() != in.columns.size()) {
        return false;
    }
    for (size_t i = 0; i < projections.size(); i++) {
        if (projections[i].kind != expr::ExprKind::REFERENCE || projections[i].ref_index != in.columns[i].id) {
            return false;
        }
    }
    return true;
}

bool LogicalPlan::IsStored(NodeId node) const {
    while (IsRename(node)) {
        node = nodes_[node].inputs[0];
    }
    return nodes_[node].kind == NodeKind::MATERIALIZED;
}

std::optional<ColumnSource> LogicalPlan::TraceStep(NodeId node, ColumnId column) const {
    const Node &n = nodes_[node];
    const auto pos = n.PositionOf(column);
    if (!pos) {
        return std::nullopt;
    }
    switch (n.kind) {
    case NodeKind::FILTER:
    case NodeKind::SORT:
    case NodeKind::EXCHANGE:
        return ColumnSource{0, nodes_[n.inputs[0]].columns[*pos].id};
    case NodeKind::PROJECTION: {
        const auto &e = n.Op<exec::ProjectionTemplate>().projections[*pos];
        if (e.kind != expr::ExprKind::REFERENCE) {
            return std::nullopt;
        }
        return ColumnSource{0, static_cast<ColumnId>(e.ref_index)};
    }
    case NodeKind::AGGREGATE: {
        // A group's rows all share its key.
        const auto &groups = n.Op<exec::AggregateTemplate>().group_keys;
        if (*pos >= groups.size() || groups[*pos].kind != expr::ExprKind::REFERENCE) {
            return std::nullopt;
        }
        return ColumnSource{0, static_cast<ColumnId>(groups[*pos].ref_index)};
    }
    case NodeKind::JOIN: {
        const auto kind = n.Op<exec::JoinTemplate>().kind;
        if (HasLeftColumns(kind) && nodes_[n.inputs[0]].Outputs(column)) {
            return ColumnSource{0, column};
        }
        if (HasRightColumns(kind) && kind != exec::JoinKind::SINGLE && nodes_[n.inputs[1]].Outputs(column)) {
            return ColumnSource{1, column};
        }
        return std::nullopt;
    }
    default:
        // Scans end the trace; filtering below the rest changes their output.
        return std::nullopt;
    }
}

std::optional<ScanColumn> LogicalPlan::TraceToScan(NodeId node, ColumnId column) const {
    ValidateCaches();
    std::vector<uint64_t> path;
    std::optional<ScanColumn> result;
    NodeId cur = node;
    ColumnId col = column;
    while (true) {
        const uint64_t key = CacheKey(cur, col);
        if (auto it = scan_columns_.find(key); it != scan_columns_.end()) {
            result = it->second;
            break;
        }
        path.push_back(key);
        const Node &n = nodes_[cur];
        if (n.kind == NodeKind::SCAN) {
            if (auto pos = n.PositionOf(col)) {
                uint32_t file_column = *pos;
                const auto &projection = n.AsScan().projection;
                if (projection && !projection->empty()) {
                    file_column = projection->at(*pos);
                }
                result = ScanColumn{cur, *pos, file_column};
            }
            break;
        }
        auto step = TraceStep(cur, col);
        if (!step) {
            break;
        }
        cur = n.inputs[step->input];
        col = step->column;
    }
    for (uint64_t key : path) {
        scan_columns_[key] = result;
    }
    return result;
}

std::string LogicalPlan::ToString() const {
    std::ostringstream out;
    for (NodeId id : TopologicalOrder()) {
        const Node &n = nodes_[id];
        out << "#" << id << " " << NodeKindName(n.kind);
        if (n.kind == NodeKind::SCAN) {
            out << " " << n.AsScan().source->name;
        }
        if (!n.inputs.empty()) {
            out << " <-";
            for (NodeId in : n.inputs) {
                out << " #" << in;
            }
        }
        out << " [";
        for (size_t i = 0; i < n.columns.size(); i++) {
            out << (i ? ", " : "") << n.columns[i].info.name << ":" << n.columns[i].id;
        }
        out << "]";
        if (n.kind == NodeKind::EXCHANGE) {
            out << " partitions=" << n.AsExchange().partitions;
        }
        if (n.kind == NodeKind::AGGREGATE && n.HasOp()) {
            const auto phase = n.Op<exec::AggregateTemplate>().phase;
            out << (phase == exec::AggregatePhase::PARTIAL ? " partial" : phase == exec::AggregatePhase::FINAL ? " final" : "");
        }
        if (n.kind == NodeKind::MATERIALIZED) {
            out << " " << n.AsMaterialized().set_ident << " partitions=" << n.AsMaterialized().partitions;
        }
        if (n.estimated_rows) {
            out << " rows~" << *n.estimated_rows;
        }
        out << (id == root ? "  (root)" : "") << "\n";
    }
    return out.str();
}

void LogicalPlan::ValidateCaches() const {
    if (cache_version_ == version_) {
        return;
    }
    cache_version_ = version_;
    scan_columns_.clear();

    topological_order_.clear();
    std::vector<bool> visited(nodes_.size(), false);
    std::vector<std::pair<NodeId, size_t>> stack;
    if (root < nodes_.size()) {
        stack.emplace_back(root, 0);
        visited[root] = true;
    }
    while (!stack.empty()) {
        auto &[node, next_input] = stack.back();
        const auto &inputs = nodes_[node].inputs;
        if (next_input < inputs.size()) {
            const NodeId in = inputs[next_input++];
            if (!visited[in]) {
                visited[in] = true;
                stack.emplace_back(in, 0);
            }
            continue;
        }
        topological_order_.push_back(node);
        stack.pop_back();
    }

    consumers_.assign(nodes_.size(), {});
    for (NodeId node : topological_order_) {
        for (NodeId in : nodes_[node].inputs) {
            consumers_[in].push_back(node);
        }
    }
}

//===----------------------------------------------------------------------===//
// Serialization
//===----------------------------------------------------------------------===//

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

void WriteScan(duckdb::Serializer &s, const ScanSource &scan) {
    s.WriteProperty(100, "id", scan.id);
    s.WriteProperty(101, "source", *scan.source);
    s.WriteProperty(102, "has_projection", scan.projection != nullptr);
    if (scan.projection) {
        WriteVector(s, 103, "projection", *scan.projection);
    }
    s.WriteProperty(104, "has_filter", scan.pushed_filter != nullptr);
    if (scan.pushed_filter) {
        s.WriteProperty(105, "filter", *scan.pushed_filter);
    }
}

std::shared_ptr<ScanSource> ReadScan(duckdb::Deserializer &d) {
    auto scan = std::make_shared<ScanSource>();
    scan->id = d.ReadProperty<uint32_t>(100, "id");
    scan->source = std::make_shared<const SourceDescriptor>(d.ReadProperty<SourceDescriptor>(101, "source"));
    if (d.ReadProperty<bool>(102, "has_projection")) {
        scan->projection = std::make_shared<std::vector<uint32_t>>(ReadVector<uint32_t>(d, 103, "projection"));
    }
    if (d.ReadProperty<bool>(104, "has_filter")) {
        scan->pushed_filter = std::make_shared<expr::ExprNode>(d.ReadProperty<expr::ExprNode>(105, "filter"));
    }
    return scan;
}

void WriteMaterialized(duckdb::Serializer &s, const MaterializedInput &m) {
    s.WriteProperty(100, "set_name", m.set_ident);
    WriteVector(s, 101, "keys", m.keys);
    s.WriteProperty(102, "partitions", m.partitions);
    s.WriteProperty(103, "has_stats", m.stats.has_value());
    if (m.stats) {
        s.WriteProperty(104, "rows", m.stats->rows);
        s.WriteProperty(105, "bytes", m.stats->bytes);
    }
    s.WriteProperty(106, "has_assumed_rows", m.assumed_rows.has_value());
    s.WriteProperty(107, "assumed_rows", m.assumed_rows.value_or(0));
}

MaterializedInput ReadMaterialized(duckdb::Deserializer &d) {
    MaterializedInput m;
    m.set_ident = d.ReadProperty<std::string>(100, "set_name");
    m.keys = ReadVector<ColumnId>(d, 101, "keys");
    m.partitions = d.ReadProperty<uint32_t>(102, "partitions");
    if (d.ReadProperty<bool>(103, "has_stats")) {
        RuntimeStats stats;
        stats.rows = d.ReadProperty<uint64_t>(104, "rows");
        stats.bytes = d.ReadProperty<uint64_t>(105, "bytes");
        m.stats = stats;
    }
    if (d.ReadProperty<bool>(106, "has_assumed_rows")) {
        m.assumed_rows = d.ReadProperty<uint64_t>(107, "assumed_rows");
    } else {
        d.ReadProperty<uint64_t>(107, "assumed_rows");
    }
    return m;
}

} // namespace

void LogicalPlan::Serialize(duckdb::Serializer &s) const {
    const std::vector<NodeId> &order = TopologicalOrder();
    std::unordered_map<NodeId, NodeId> renumbered;
    for (NodeId n : order) {
        renumbered.emplace(n, static_cast<NodeId>(renumbered.size()));
    }
    s.WriteList(100, "nodes", order.size(), [&](duckdb::Serializer::List &list, duckdb::idx_t i) {
        const Node &n = nodes_[order[i]];
        list.WriteObject([&](duckdb::Serializer &ns) {
            std::vector<NodeId> inputs;
            for (NodeId in : n.inputs) {
                inputs.push_back(renumbered.at(in));
            }
            std::vector<ColumnId> ids;
            std::vector<Column> infos;
            for (const auto &c : n.columns) {
                ids.push_back(c.id);
                infos.push_back(c.info);
            }
            ns.WriteProperty(100, "kind", static_cast<uint8_t>(n.kind));
            WriteVector(ns, 101, "inputs", inputs);
            WriteVector(ns, 102, "column_ids", ids);
            WriteVector(ns, 103, "columns", infos);
            ns.WriteProperty(104, "has_estimate", n.estimated_rows.has_value());
            ns.WriteProperty(105, "estimate", n.estimated_rows.value_or(0));
            ns.WriteProperty(106, "has_op", n.HasOp());
            if (n.HasOp()) {
                ns.WriteObject(107, "op", [&](duckdb::Serializer &os) {
                    os.WriteProperty(100, "type", static_cast<uint8_t>(n.Op().type));
                    n.Op().Serialize(os);
                });
            }
            if (n.kind == NodeKind::SCAN) {
                ns.WriteObject(108, "scan", [&](duckdb::Serializer &os) { WriteScan(os, n.AsScan()); });
            }
            if (n.kind == NodeKind::MATERIALIZED) {
                ns.WriteObject(109, "materialized", [&](duckdb::Serializer &os) { WriteMaterialized(os, n.AsMaterialized()); });
            }
            const auto phase = n.HasOp() && n.Op().type == exec::OpType::AGGREGATE
                                   ? n.Op<exec::AggregateTemplate>().phase
                                   : exec::AggregatePhase::COMPLETE;
            ns.WritePropertyWithDefault<uint8_t>(110, "aggregate_phase", static_cast<uint8_t>(phase), 0);
        });
    });
    s.WriteProperty(101, "root", renumbered.at(root));
    s.WriteProperty(102, "round", aqe_round);
    s.WriteProperty(103, "next_column", next_column_);
    s.WriteProperty(104, "next_scan", next_scan_);
    s.WriteProperty(105, "name", name);
    s.WriteProperty(106, "has_root_split", root_split.has_value());
    if (root_split) {
        WriteVector(s, 107, "root_split_keys", root_split->keys);
        s.WriteProperty(108, "root_split_partitions", root_split->partitions);
    }
}

LogicalPlan LogicalPlan::Deserialize(duckdb::Deserializer &d) {
    LogicalPlan plan;
    d.ReadList(100, "nodes", [&](duckdb::Deserializer::List &list, duckdb::idx_t) {
        list.ReadObject([&](duckdb::Deserializer &nd) {
            Node n;
            n.kind = static_cast<NodeKind>(nd.ReadProperty<uint8_t>(100, "kind"));
            n.inputs = ReadVector<NodeId>(nd, 101, "inputs");
            const auto ids = ReadVector<ColumnId>(nd, 102, "column_ids");
            const auto infos = ReadVector<Column>(nd, 103, "columns");
            for (size_t i = 0; i < ids.size() && i < infos.size(); i++) {
                n.columns.push_back({ids[i], infos[i]});
            }
            const bool has_estimate = nd.ReadProperty<bool>(104, "has_estimate");
            const auto estimate = nd.ReadProperty<uint64_t>(105, "estimate");
            if (has_estimate) {
                n.estimated_rows = estimate;
            }
            if (nd.ReadProperty<bool>(106, "has_op")) {
                nd.ReadObject(107, "op", [&](duckdb::Deserializer &od) {
                    const auto type = static_cast<exec::OpType>(od.ReadProperty<uint8_t>(100, "type"));
                    n.data = exec::OperatorTemplate::DeserializeOperator(type, od);
                });
            }
            if (n.kind == NodeKind::SCAN) {
                nd.ReadObject(108, "scan", [&](duckdb::Deserializer &od) { n.data = ReadScan(od); });
            }
            if (n.kind == NodeKind::MATERIALIZED) {
                nd.ReadObject(109, "materialized", [&](duckdb::Deserializer &od) { n.data = ReadMaterialized(od); });
            }
            const auto phase = nd.ReadPropertyWithExplicitDefault<uint8_t>(110, "aggregate_phase", 0);
            if (phase != 0 && n.HasOp() && n.Op().type == exec::OpType::AGGREGATE) {
                // Freshly deserialized: not shared with any other node yet.
                std::static_pointer_cast<exec::AggregateTemplate>(n.OpPtr())->phase =
                    static_cast<exec::AggregatePhase>(phase);
            }
            plan.Insert(std::move(n));
        });
    });
    plan.root = d.ReadProperty<NodeId>(101, "root");
    plan.aqe_round = d.ReadProperty<uint32_t>(102, "round");
    plan.next_column_ = d.ReadProperty<ColumnId>(103, "next_column");
    plan.next_scan_ = d.ReadProperty<uint32_t>(104, "next_scan");
    plan.name = d.ReadProperty<std::string>(105, "name");
    if (d.ReadProperty<bool>(106, "has_root_split")) {
        Exchange split;
        split.keys = ReadVector<ColumnId>(d, 107, "root_split_keys");
        split.partitions = d.ReadProperty<uint32_t>(108, "root_split_partitions");
        plan.root_split = std::move(split);
    }
    return plan;
}

} // namespace plume::plan
