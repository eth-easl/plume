#include "plume/expression/expression.hpp"

#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/serializer.hpp"

namespace plume::expr {

bool ExprNode::Equals(const ExprNode &other) const {
    if (kind != other.kind) return false;
    if (!(return_type == other.return_type)) return false;
    if (ref_index != other.ref_index) return false;
    if (constant.IsNull() != other.constant.IsNull()) return false;
    if (!constant.IsNull() && !(constant == other.constant)) return false;
    if (func_name != other.func_name) return false;
    if (expr_type != other.expr_type) return false;
    if (try_cast != other.try_cast) return false;
    if (children.size() != other.children.size()) return false;
    for (size_t i = 0; i < children.size(); i++) {
        if (!children[i].Equals(other.children[i])) return false;
    }
    return true;
}

void ExprNode::Serialize(duckdb::Serializer &s) const {
    s.WriteProperty(100, "kind", static_cast<uint8_t>(kind));
    s.WriteProperty(101, "return_type", return_type);
    s.WriteProperty(102, "ref_index", ref_index);
    s.WriteProperty(103, "expr_type", expr_type);
    s.WriteProperty(104, "try_cast", try_cast);
    s.WriteProperty(105, "func_name", func_name);
    s.WriteProperty(106, "constant", constant);
    s.WriteList(107, "children", children.size(), [&](duckdb::Serializer::List &list, duckdb::idx_t i) {
        list.WriteElement(children[i]);
    });
}

ExprNode ExprNode::Deserialize(duckdb::Deserializer &d) {
    ExprNode n;
    n.kind = static_cast<ExprKind>(d.ReadProperty<uint8_t>(100, "kind"));
    n.return_type = d.ReadProperty<ColumnType>(101, "return_type");
    n.ref_index = d.ReadProperty<uint32_t>(102, "ref_index");
    n.expr_type = d.ReadProperty<uint8_t>(103, "expr_type");
    n.try_cast = d.ReadProperty<bool>(104, "try_cast");
    n.func_name = d.ReadProperty<std::string>(105, "func_name");
    n.constant = d.ReadProperty<duckdb::Value>(106, "constant");
    d.ReadList(107, "children", [&](duckdb::Deserializer::List &list, duckdb::idx_t /*i*/) {
        n.children.push_back(list.ReadElement<ExprNode>());
    });
    return n;
}

void OffsetReferences(expr::ExprNode &node, uint32_t delta) {
    if (node.kind == expr::ExprKind::REFERENCE) {
        node.ref_index += delta;
    }
    for (auto &child : node.children) {
        OffsetReferences(child, delta);
    }
}

std::string FormatExpr(const ExprNode &e, const Schema *s) {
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
        return std::string(fn) + FormatExpr(e.children[0], s) + " AS " + e.return_type.ToString() + ")";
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
        return "<unknown-expr>";
    }
}

std::string FormatExprList(const std::vector<ExprNode> &exprs, const Schema *s) {
    std::string r;
    for (size_t i = 0; i < exprs.size(); i++) {
        if (i) r += ", ";
        r += FormatExpr(exprs[i], s);
    }
    return r;
}

} // namespace plume::expr
