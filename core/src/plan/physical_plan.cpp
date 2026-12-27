#include "plume/plan/physical_plan.hpp"

#include "plume/execution/operators/aggregate.hpp"
#include "plume/execution/operators/dynamic_filter.hpp"
#include "plume/execution/operators/expand.hpp"
#include "plume/execution/operators/filter.hpp"
#include "plume/execution/operators/join.hpp"
#include "plume/execution/operators/limit.hpp"
#include "plume/execution/operators/projection.hpp"
#include "plume/execution/operators/sort.hpp"
#include "plume/execution/operators/top_n.hpp"
#include "plume/execution/operators/window.hpp"

#include <algorithm>
#include <sstream>

namespace plume::plan {

namespace {

// --- name helpers ---

static const char *TypeIdName(TypeId id) {
    switch (id) {
    case TypeId::BOOLEAN: return "BOOLEAN";
    case TypeId::INT8:    return "INT8";
    case TypeId::INT16:   return "INT16";
    case TypeId::INT32:   return "INT32";
    case TypeId::INT64:   return "INT64";
    case TypeId::HUGEINT: return "HUGEINT";
    case TypeId::FLOAT:   return "FLOAT";
    case TypeId::DOUBLE:  return "DOUBLE";
    case TypeId::VARCHAR: return "VARCHAR";
    case TypeId::DECIMAL: return "DECIMAL";
    case TypeId::DATE:    return "DATE";
    case TypeId::TIME:    return "TIME";
    }
    return "?";
}

static const char *JoinKindName(exec::JoinKind k) {
    switch(k) {
    case exec::JoinKind::INNER:      return "INNER";
    case exec::JoinKind::LEFT:       return "LEFT";
    case exec::JoinKind::RIGHT:      return "RIGHT";
    case exec::JoinKind::OUTER:      return "OUTER";
    case exec::JoinKind::SEMI:       return "SEMI";
    case exec::JoinKind::ANTI:       return "ANTI";
    case exec::JoinKind::SINGLE:     return "SINGLE";
    case exec::JoinKind::MARK:       return "MARK";
    case exec::JoinKind::RIGHT_SEMI: return "RIGHT_SEMI";
    case exec::JoinKind::RIGHT_ANTI: return "RIGHT_ANTI";
    }
    return "?";
}

static std::string ColumnTypeName(const ColumnType &t) {
    if (t.id == TypeId::DECIMAL) {
        return "DECIMAL(" + std::to_string(t.decimal_width) + "," + std::to_string(t.decimal_scale) + ")";
    }
    return TypeIdName(t.id);
}

static std::string FormatSchema(const Schema &schema) {
    std::string result;
    for (size_t i = 0; i < schema.columns.size(); i++) {
        if (i) result += ", ";
        const auto &col = schema.columns[i];
        result += col.name + ": " + ColumnTypeName(col.type);
    }
    return result;
}

// --- expression formatting ---

static std::string FormatExpr(const ExprNode &e, const Schema *s);

static std::string FormatExprList(const std::vector<ExprNode> &exprs, const Schema *s) {
    std::string r;
    for (size_t i = 0; i < exprs.size(); i++) {
        if (i) r += ", ";
        r += FormatExpr(exprs[i], s);
    }
    return r;
}

static std::string FormatExpr(const ExprNode &e, const Schema *s) {
    using ET = duckdb::ExpressionType;
    switch (e.kind) {
    case ExprKind::REFERENCE:
        if (s && e.ref_index < s->columns.size())
            return s->columns[e.ref_index].name;
        return "#" + std::to_string(e.ref_index);
    case ExprKind::CONSTANT:
        return e.constant.ToString();
    case ExprKind::FUNCTION:
        return e.func_name + "(" + FormatExprList(e.children, s) + ")";
    case ExprKind::COMPARISON: {
        const char *op = "?";
        switch (static_cast<ET>(e.expr_type)) {
        case ET::COMPARE_EQUAL:                op = "=";  break;
        case ET::COMPARE_NOTEQUAL:             op = "<>"; break;
        case ET::COMPARE_LESSTHAN:             op = "<";  break;
        case ET::COMPARE_GREATERTHAN:          op = ">";  break;
        case ET::COMPARE_LESSTHANOREQUALTO:    op = "<="; break;
        case ET::COMPARE_GREATERTHANOREQUALTO: op = ">="; break;
        default: break;
        }
        return FormatExpr(e.children[0], s) + " " + op + " " + FormatExpr(e.children[1], s);
    }
    case ExprKind::CONJUNCTION: {
        const char *op = static_cast<ET>(e.expr_type) == ET::CONJUNCTION_AND ? " AND " : " OR ";
        std::string r;
        for (size_t i = 0; i < e.children.size(); i++) {
            if (i) r += op;
            r += FormatExpr(e.children[i], s);
        }
        return r;
    }
    case ExprKind::OPERATOR:
        switch (static_cast<ET>(e.expr_type)) {
        case ET::OPERATOR_NOT:         return "NOT " + FormatExpr(e.children[0], s);
        case ET::OPERATOR_IS_NULL:     return FormatExpr(e.children[0], s) + " IS NULL";
        case ET::OPERATOR_IS_NOT_NULL: return FormatExpr(e.children[0], s) + " IS NOT NULL";
        default:                       return "op(" + FormatExprList(e.children, s) + ")";
        }
    case ExprKind::CAST: {
        const char *fn = e.try_cast ? "TRY_CAST(" : "CAST(";
        return std::string(fn) + FormatExpr(e.children[0], s) + " AS " + ColumnTypeName(e.return_type) + ")";
    }
    case ExprKind::CASE_EXPR: {
        std::string r = "CASE";
        for (size_t i = 0; i + 1 < e.children.size(); i += 2)
            r += " WHEN " + FormatExpr(e.children[i], s) + " THEN " + FormatExpr(e.children[i + 1], s);
        if (!e.children.empty() && e.children.size() % 2 == 1)
            r += " ELSE " + FormatExpr(e.children.back(), s);
        return r + " END";
    }
    case ExprKind::BETWEEN:
        if (e.children.size() == 3)
            return FormatExpr(e.children[0], s) + " BETWEEN " +
                   FormatExpr(e.children[1], s) + " AND " + FormatExpr(e.children[2], s);
        return "BETWEEN(?)";
    case ExprKind::AGGREGATE:
        return e.func_name + "(" + FormatExprList(e.children, s) + ")";
    default:
        return "expr";
    }
}

// The schema after `op`, given the schema before it (FILTER / LIMIT / ORDER_BY / TOP_N keep it).
static void AdvanceSchema(const exec::OperatorTemplate &op, Schema &current) {
    switch (op.type) {
    case exec::OpType::JOIN:
        current = exec::JoinSchema(static_cast<const exec::JoinTemplate &>(op), current);
        break;
    case exec::OpType::PROJECTION:
        current = exec::ProjectionSchema(static_cast<const exec::ProjectionTemplate &>(op).projections, current);
        break;
    case exec::OpType::AGGREGATE:
        current = exec::AggregateSchema(static_cast<const exec::AggregateTemplate &>(op), current);
        break;
    case exec::OpType::EXPAND:
        current = exec::ExpandSchema(static_cast<const exec::ExpandTemplate &>(op), current);
        break;
    case exec::OpType::WINDOW:
        current = exec::WindowSchema(static_cast<const exec::WindowTemplate &>(op), current);
        break;
    default:
        break;
    }
}

// --- operator detail printing ---

// Prints each pipeline operator on its own line with `prefix`, using `s` (the
// pipeline input schema) to resolve column references by name.
static void PrintOperators(std::ostream &out, const exec::PipelineTemplate &pipeline,
                           const std::string &prefix) {
    out << prefix << "operators:" << std::endl;
    Schema current = pipeline.input_schema;
    const Schema *s = &current;
    for (size_t i = 0; i < pipeline.operators.size(); i++) {
        const auto &op = pipeline.operators[i];
        out << prefix << " " << i << ": ";
        switch (op->type) {
        case exec::OpType::JOIN: {
            const auto *j = static_cast<const exec::JoinTemplate*>(op.get());
            out << "JOIN";
            out << " { left=[";
            for (size_t i = 0; i < j->left_keys.size(); i++) {
                if (i) out << ", ";
                uint32_t k = j->left_keys[i];
                out << (k < s->columns.size() ? s->columns[k].name : "#" + std::to_string(k));
            }
            out << "], right=[";
            for (size_t i = 0; i < j->right_keys.size(); i++) {
                if (i) out << ", ";
                uint32_t k = j->right_keys[i];
                out << (k < j->right_schema.columns.size() ? j->right_schema.columns[k].name
                                                           : "#" + std::to_string(k));
            }
            out << "], kind=" << JoinKindName(j->kind) << " }";
            break;
        }
        case exec::OpType::PROJECTION: {
            const auto *p = static_cast<const exec::ProjectionTemplate*>(op.get());
            out << "PROJECTION { projections: [ " << FormatExprList(p->projections, s) << " ] }";
            break;
        }
        case exec::OpType::FILTER: {
            const auto *f = static_cast<const exec::FilterTemplate*>(op.get());
            out << "FILTER { filter: " << FormatExpr(f->filter, s) << " }";
            break;
        }
        case exec::OpType::LIMIT: {
            const auto *l = static_cast<const exec::LimitTemplate*>(op.get());
            out << "LIMIT { ";
            if (l->has_limit) {
                out << "limit: " << l->limit;
                if (l->offset > 0) out << ", ";
            }
            if (l->offset > 0) out << "offset: " << l->offset;
            out << " }";
            break;
        }
        case exec::OpType::AGGREGATE: {
            const auto *a = static_cast<const exec::AggregateTemplate*>(op.get());
            out << "AGGREGATE { ";
            if (!a->group_keys.empty())
                out << "group_keys: [ " << FormatExprList(a->group_keys, s) << " ]";
            if (!a->aggregates.empty()) {
                if (!a->group_keys.empty()) out << ", ";
                out << "aggregates: [ ";
                for (size_t i = 0; i < a->aggregates.size(); i++) {
                    if (i) out << ", ";
                    const auto &agg = a->aggregates[i];
                    out << agg.func_name << "(";
                    for (size_t j = 0; j < agg.arguments.size(); j++) {
                        if (j) out << ", ";
                        out << FormatExpr(agg.arguments[j], s);
                    }
                    out << ") → " << ColumnTypeName(agg.return_type);
                }
                out << " ]";
            }
            out << " }";
            break;
        }
        case exec::OpType::ORDER_BY: {
            const auto *srt = static_cast<const exec::SortTemplate*>(op.get());
            out << "ORDER_BY { sort_keys: [ ";
            for (size_t i = 0; i < srt->sort_keys.size(); i++) {
                if (i) out << ", ";
                const auto &k = srt->sort_keys[i];
                out << FormatExpr(k.expr, s);
                out << (k.order == exec::SortOrder::ASCENDING ? " ASC" : " DESC");
                if (k.null_order == exec::NullOrder::NULLS_FIRST) out << " NULLS FIRST";
            }
            out << " ] }";
            break;
        }
        case exec::OpType::DYNAMIC_FILTER_BUILD: {
            const auto *d = static_cast<const exec::DynamicFilterBuildTemplate*>(op.get());
            out << "DYNAMIC_FILTER_BUILD { filter: " << d->filter_id << ", column: "
                << (d->column < s->columns.size() ? s->columns[d->column].name : "#" + std::to_string(d->column))
                << ", max_values: " << d->max_values << ", bloom_bits: " << d->bloom_bits << " }";
            break;
        }
        case exec::OpType::WINDOW: {
            const auto *w = static_cast<const exec::WindowTemplate*>(op.get());
            out << "WINDOW {";
            for (const auto &f : w->functions) {
                static const char *kinds[] = {"", "row_number", "rank", "dense_rank"};
                out << " " << (f.kind == exec::WindowFunctionKind::AGGREGATE ? f.func_name : kinds[static_cast<int>(f.kind)])
                    << "(" << FormatExprList(f.arguments, s) << ") over (partition by [" << FormatExprList(f.partitions, s)
                    << "] order by [";
                for (size_t k = 0; k < f.orders.size(); k++) {
                    out << (k ? ", " : "") << FormatExpr(f.orders[k].expr, s)
                        << (f.orders[k].order == exec::SortOrder::ASCENDING ? " ASC" : " DESC");
                }
                out << "] frame " << static_cast<int>(f.frame) << ")";
            }
            out << " }";
            break;
        }
        case exec::OpType::EXPAND: {
            const auto *e = static_cast<const exec::ExpandTemplate*>(op.get());
            out << "EXPAND {";
            for (const auto &list : e->projections) {
                out << " [ " << FormatExprList(list, s) << " ]";
            }
            out << " }";
            break;
        }
        default:
            out << "OP(" << static_cast<int>(op->type) << ")";
        }
        out << std::endl;

        // Advance the display schema past this operator so the next one's
        // column references resolve against its actual input, not the stage's.
        AdvanceSchema(*op, current);
    }
}

// --- tree stage printing ---

static std::string StageKindName(const Stage &stage) {
    if (stage.IsLeaf()) {
        return SourceTypeName(static_cast<const LeafStage &>(stage).scan->source->type);
    }
    if (stage.IsMaterialized()) {
        return "MATERIALIZED " + static_cast<const MaterializedStage &>(stage).set_name;
    }
    return "STAGE";
}

// Prints a stage and all its upstream stages recursively as a tree.
//
// `indent`  — the prefix inherited from the parent (determines the continuing
//             vertical bar lines). Empty for the root stage.
// `is_last` — whether this stage is the last child of its parent (selects
//             └─ vs ├─ and the continuation character for body lines).
// `label`   — optional short annotation appended to the header (e.g. "← probe").
static void PrintStageTree(std::ostream &out, const PhysicalPlan &plan, size_t idx,
                           const std::string &indent, bool is_last,
                           const std::string &label = "") {
    const Stage &stage = *plan.stages.at(idx);

    // header line
    const std::string connector = indent.empty() ? "" : (is_last ? "└─ " : "├─ ");
    out << indent << connector << "Stage #" << idx << "  ["
        << StageKindName(stage) << "]";
    if (!label.empty()) out << " " << label;
    if (stage.LeadsWithJoin()) out << "  (join)";
    if (stage.IsUnion()) out << "  (union)";
    out << std::endl;

    const std::string child_ident = indent + (is_last || indent.empty() ? "   " : "│  ");
    const std::string body_ident = child_ident + (stage.input_stages.empty() ? "  " : "│ ");

    // stage information (resolved from the leaf stage's data source)
    if (stage.IsLeaf()) {
        const auto &leaf = static_cast<const LeafStage &>(stage);
        const auto &src = *leaf.scan->source;
        if (src.type == SourceType::LOCAL_TABLE) {
            out << body_ident << "table:  " << src.name << std::endl;
        } else {
            out << body_ident << "path:   " << src.name << std::endl;
        }
        out << body_ident << "source_splits: " << leaf.source_splits << std::endl;
    }
    if (stage.LeadsWithJoin()) {
        auto join = std::static_pointer_cast<exec::JoinTemplate>(stage.pipeline.operators[0]);
        out << body_ident << "input:  left ->  " << FormatSchema(stage.pipeline.input_schema) << std::endl;
        out << body_ident << "input:  right -> " << FormatSchema(join->right_schema) << std::endl;
    } else {
        out << body_ident << "input:  " << FormatSchema(stage.pipeline.input_schema) << std::endl;
    }
    out << body_ident << "output: " << FormatSchema(stage.output_schema) << std::endl;
    if (stage.pipeline.output_split.partitions > 1) {
        out << body_ident << "split:  " << stage.pipeline.output_split.partitions << " partitions (";
        for (const auto& col : stage.pipeline.output_split.key_columns) {
            out << col << ", ";
        }
        out.seekp(-2, out.cur);
        out << ")" << std::endl;
    }

    // dynamic filters (the filter graph isn't part of the stage tree, so name both ends)
    const auto &in_cols = stage.pipeline.input_schema.columns;
    for (const auto &in : stage.dynamic_filter_inputs) {
        out << body_ident << "dynfilter #" << in.filter_id << ": "
            << (in.scan_column < in_cols.size() ? in_cols[in.scan_column].name : "#" + std::to_string(in.scan_column))
            << " (file column " << in.file_column << ") <- Stage #" << in.source_stage
            << (in.prune ? "  (prune)" : "  (probe)") << std::endl;
    }
    for (uint32_t f : stage.dynamic_filter_outputs) {
        out << body_ident << "dynfilter #" << f << " -> ";
        bool first = true;
        for (const auto &consumer : plan.stages) {
            for (const auto &in : consumer->dynamic_filter_inputs) {
                if (in.filter_id == f && in.source_stage == idx) {
                    out << (first ? "" : ", ") << "Stage #" << consumer->idx;
                    first = false;
                    break;
                }
            }
        }
        out << std::endl;
    }

    // stage operators
    PrintOperators(out, stage.pipeline, body_ident);

    // print children
    if (!stage.input_stages.empty()) {
        out << body_ident << std::endl;
        for (size_t i = 0; i < stage.input_stages.size(); i++) {
            bool child_last = (i + 1 == stage.input_stages.size());
            std::string child_label;
            if (stage.LeadsWithJoin() && stage.input_stages.size() == 2)
                child_label = (i == 0) ? "← probe" : "← build";
            PrintStageTree(out, plan, stage.input_stages[i], child_ident, child_last, child_label);
            if (!child_last) out << child_ident << "│" << std::endl;
        }
    }
}

} // namespace

//===----------------------------------------------------------------------===//
// Stage
//===----------------------------------------------------------------------===//

bool Stage::PrunesByDynFilter() const {
    return std::any_of(dynamic_filter_inputs.begin(), dynamic_filter_inputs.end(),
                       [](const DynamicFilterInput &in) { return in.prune; });
}

bool Stage::RunsOnEmptyInput(size_t in_idx) const {
    for (const auto &op : pipeline.operators) {
        if (op->type == exec::OpType::AGGREGATE &&
            static_cast<const exec::AggregateTemplate &>(*op).group_keys.empty()) {
            return true;
        }
    }
    if (!LeadsWithJoin()) {
        return false;
    }
    switch (static_cast<const exec::JoinTemplate &>(*pipeline.operators[0]).kind) {
    case exec::JoinKind::OUTER:
        return true;
    case exec::JoinKind::LEFT:
    case exec::JoinKind::ANTI:
    case exec::JoinKind::SINGLE:
    case exec::JoinKind::MARK:
        return in_idx == 1; // every probe row survives an empty build side
    case exec::JoinKind::RIGHT:
    case exec::JoinKind::RIGHT_ANTI:
        return in_idx == 0; // every build row survives an empty probe side
    default:
        return false;
    }
}

std::vector<uint32_t> Stage::DynFilterSourceStages(bool prune_only) const {
    std::vector<uint32_t> out;
    for (const auto &in : dynamic_filter_inputs) {
        if (!prune_only || in.prune) {
            out.push_back(in.source_stage);
        }
    }
    std::sort(out.begin(), out.end());
    out.erase(std::unique(out.begin(), out.end()), out.end());
    return out;
}

// --- one-line stage summary ---

static std::string Shorten(std::string text, size_t max) {
    for (char &c : text) {
        if (c == '\n' || c == '\r' || c == '\t') c = ' ';
    }
    if (text.size() <= max) return text;
    // Cut at a UTF-8 character boundary
    size_t cut = max;
    while (cut > 0 && (static_cast<unsigned char>(text[cut]) & 0xC0) == 0x80) cut--;
    return text.substr(0, cut) + "…";
}

static std::string ColumnName(const Schema &s, uint32_t k) {
    return k < s.columns.size() ? s.columns[k].name : "#" + std::to_string(k);
}

static std::string SortKeys(const std::vector<exec::SortKey> &keys, const Schema *s) {
    std::string r;
    for (size_t i = 0; i < keys.size(); i++) {
        r += (i ? ", " : "") + FormatExpr(keys[i].expr, s) + (keys[i].order == exec::SortOrder::ASCENDING ? "" : " DESC");
    }
    return r;
}

// One operator as NAME(detail), against `s`, the schema of its input.
static std::string OperatorSummary(const exec::OperatorTemplate &op, const Schema &s) {
    constexpr size_t kDetail = 72;
    switch (op.type) {
    case exec::OpType::JOIN: {
        const auto &j = static_cast<const exec::JoinTemplate &>(op);
        std::string keys;
        for (size_t i = 0; i < j.left_keys.size() && i < j.right_keys.size(); i++) {
            keys += (i ? ", " : "") + ColumnName(s, j.left_keys[i]) + " = " + ColumnName(j.right_schema, j.right_keys[i]);
        }
        std::string kind = JoinKindName(j.kind);
        std::transform(kind.begin(), kind.end(), kind.begin(), [](unsigned char c) { return std::tolower(c); });
        return "JOIN(" + Shorten(kind + (keys.empty() ? "" : ": " + keys), kDetail) + ")";
    }
    case exec::OpType::PROJECTION: {
        const auto &p = static_cast<const exec::ProjectionTemplate &>(op);
        return "PROJECTION(" + std::to_string(p.projections.size()) + " col" + (p.projections.size() == 1 ? "" : "s") + ")";
    }
    case exec::OpType::FILTER:
        return "FILTER(" + Shorten(FormatExpr(static_cast<const exec::FilterTemplate &>(op).filter, &s), kDetail) + ")";
    case exec::OpType::LIMIT: {
        const auto &l = static_cast<const exec::LimitTemplate &>(op);
        std::string r = l.has_limit ? std::to_string(l.limit) : "all";
        if (l.offset > 0) r += " offset " + std::to_string(l.offset);
        return "LIMIT(" + r + ")";
    }
    case exec::OpType::AGGREGATE: {
        const auto &a = static_cast<const exec::AggregateTemplate &>(op);
        std::string funcs;
        for (size_t i = 0; i < a.aggregates.size(); i++) {
            funcs += (i ? ", " : "") + a.aggregates[i].func_name;
        }
        std::string r = a.group_keys.empty() ? funcs : "by " + FormatExprList(a.group_keys, &s) + (funcs.empty() ? "" : ": " + funcs);
        return "AGGREGATE(" + Shorten(r, kDetail) + ")";
    }
    case exec::OpType::ORDER_BY:
        return "ORDER_BY(" + Shorten(SortKeys(static_cast<const exec::SortTemplate &>(op).sort_keys, &s), kDetail) + ")";
    case exec::OpType::TOP_N: {
        const auto &t = static_cast<const exec::TopNTemplate &>(op);
        std::string r = std::to_string(t.limit) + (t.offset > 0 ? " offset " + std::to_string(t.offset) : "");
        return "TOP_N(" + Shorten(r + " by " + SortKeys(t.sort_keys, &s), kDetail) + ")";
    }
    case exec::OpType::DYNAMIC_FILTER_BUILD: {
        const auto &d = static_cast<const exec::DynamicFilterBuildTemplate &>(op);
        return "DYNAMIC_FILTER_BUILD(" + std::to_string(d.filter_id) + " on " + ColumnName(s, d.column) + ")";
    }
    case exec::OpType::WINDOW: {
        const auto &w = static_cast<const exec::WindowTemplate &>(op);
        static const char *kinds[] = {"", "row_number", "rank", "dense_rank"};
        std::string r;
        for (size_t i = 0; i < w.functions.size(); i++) {
            const auto &f = w.functions[i];
            r += (i ? ", " : "") + std::string(f.kind == exec::WindowFunctionKind::AGGREGATE ? f.func_name : kinds[static_cast<int>(f.kind)]);
        }
        return "WINDOW(" + Shorten(r, kDetail) + ")";
    }
    case exec::OpType::EXPAND:
        return "EXPAND(" + std::to_string(static_cast<const exec::ExpandTemplate &>(op).projections.size()) + " sets)";
    default:
        return "OP(" + std::to_string(static_cast<int>(op.type)) + ")";
    }
}

std::string Stage::Summary() const {
    std::string out = "stage " + std::to_string(idx) + " · ";
    if (IsLeaf()) {
        out += "scan " + static_cast<const LeafStage &>(*this).scan->source->name;
    } else if (IsUnion()) {
        out += "union of stages";
        for (size_t i = 0; i < input_stages.size(); i++) out += (i ? ", " : " ") + std::to_string(input_stages[i]);
    } else if (IsMaterialized()) {
        out += "materialized " + static_cast<const MaterializedStage &>(*this).set_name;
    } else if (LeadsWithJoin()) {
        out += "join";
    } else {
        out += "compute";
    }
    Schema current = pipeline.input_schema;
    std::string ops;
    for (const auto &op : pipeline.operators) {
        ops += (ops.empty() ? "" : " → ") + OperatorSummary(*op, current);
        AdvanceSchema(*op, current);
    }
    if (!ops.empty()) out += " · " + ops;
    if (pipeline.output_split.partitions > 1) {
        out += " · split " + std::to_string(pipeline.output_split.partitions);
    }
    return Shorten(out, 400);
}

std::string Stage::ToString() const {
    std::ostringstream out;
    out << "Stage " << idx << "  [" << StageKindName(*this) << "]";
    if (LeadsWithJoin()) out << "  (join)";
    if (IsUnion()) out << "  (union)";
    out << std::endl;

    const std::string body = "   ";

    if (!input_stages.empty()) {
        out << body << "inputs: ";
        for (size_t i = 0; i < input_stages.size(); i++) {
            if (i) out << ", ";
            out << "Stage " << input_stages[i];
        }
        out << std::endl;
    }
    if (IsLeaf()) {
        auto &leaf = static_cast<const LeafStage &>(*this);
        out << body << "source: " << leaf.scan->source->name << std::endl;
    }
    for (const auto &in : dynamic_filter_inputs) {
        out << body << "dynamic filter " << in.filter_id << ": column " << in.scan_column << " (file column "
            << in.file_column << ") <- Stage " << in.source_stage << (in.prune ? " (prune)" : " (probe)")
            << std::endl;
    }
    for (uint32_t f : dynamic_filter_outputs) {
        out << body << "emits dynamic filter " << f << std::endl;
    }

    PrintOperators(out, pipeline, body);

    out << body << "input:  " << FormatSchema(pipeline.input_schema) << std::endl;
    out << body << "output: " << FormatSchema(output_schema);

    if (pipeline.output_split.partitions > 1)
        out << std::endl << body << "split:  " << pipeline.output_split.partitions << " partitions";

    return out.str();
}

//===----------------------------------------------------------------------===//
// PhysicalPlan
//===----------------------------------------------------------------------===//

std::string PhysicalPlan::OutputName(size_t stage) const {
    if (stages[stage]->IsMaterialized()) {
        return static_cast<const MaterializedStage &>(*stages[stage]).set_name;
    }
    const std::string idx = std::to_string(stage);
    return aqe_round == 0 ? "out_" + idx : "out_r" + std::to_string(aqe_round) + "_" + idx;
}

std::string PhysicalPlan::ToString() const {
    std::ostringstream out;
    out << "PhysicalPlan";
    if (aqe_round > 0) {
        out << " round=" << aqe_round;
    }
    if (output_stages.size() == 1 && output_stages[0] == root_idx) {
        out << " root=" << root_idx;
    } else {
        out << " outputs=";
        for (size_t i = 0; i < output_stages.size(); i++) {
            out << (i ? "," : "") << output_stages[i];
        }
    }
    out << "  " << stages.size() << " stage" << (stages.size() == 1 ? "" : "s") << std::endl;
    out << "output: " << FormatSchema(output_schema) << std::endl;
    for (size_t s : output_stages) {
        out << std::endl;
        PrintStageTree(out, *this, s, "", true);
    }
    return out.str();
}

} // namespace plume::plan
