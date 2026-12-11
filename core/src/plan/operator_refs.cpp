#include "operator_refs.hpp"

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

namespace plume::plan {

namespace {

Result<void> MapExpression(expr::ExprNode &e, const ReferenceMap &map) {
    if (e.kind == expr::ExprKind::REFERENCE) {
        TRY(e.ref_index, map(e.ref_index));
    }
    for (auto &child : e.children) {
        TRYV(MapExpression(child, map));
    }
    return Ok();
}

Result<void> MapExpressions(std::vector<expr::ExprNode> &exprs, const ReferenceMap &map) {
    for (auto &e : exprs) {
        TRYV(MapExpression(e, map));
    }
    return Ok();
}

Result<void> MapSortKeys(std::vector<exec::SortKey> &keys, const ReferenceMap &map) {
    for (auto &k : keys) {
        TRYV(MapExpression(k.expr, map));
    }
    return Ok();
}

template <class T>
T &As(exec::OperatorTemplate &op) {
    return static_cast<T &>(op);
}

template <class T>
std::shared_ptr<exec::OperatorTemplate> Copy(const exec::OperatorTemplate &op) {
    return std::make_shared<T>(static_cast<const T &>(op));
}

Result<std::shared_ptr<exec::OperatorTemplate>> CopyTemplate(const exec::OperatorTemplate &op) {
    using exec::OpType;
    switch (op.type) {
    case OpType::FILTER:               return Copy<exec::FilterTemplate>(op);
    case OpType::PROJECTION:           return Copy<exec::ProjectionTemplate>(op);
    case OpType::AGGREGATE:            return Copy<exec::AggregateTemplate>(op);
    case OpType::ORDER_BY:             return Copy<exec::SortTemplate>(op);
    case OpType::TOP_N:                return Copy<exec::TopNTemplate>(op);
    case OpType::LIMIT:                return Copy<exec::LimitTemplate>(op);
    case OpType::EXPAND:               return Copy<exec::ExpandTemplate>(op);
    case OpType::WINDOW:               return Copy<exec::WindowTemplate>(op);
    case OpType::JOIN:                 return Copy<exec::JoinTemplate>(op);
    case OpType::DYNAMIC_FILTER_BUILD: return Copy<exec::DynamicFilterBuildTemplate>(op);
    case OpType::INVALID:              break;
    }
    return Error("CopyTemplate: unknown operator type.", ErrorKind::InvalidInput);
}

} // namespace

Result<void> MapReferences(exec::OperatorTemplate &op,
        const ReferenceMap &left, const ReferenceMap &right, const ReferenceMap &combined) {
    using exec::OpType;
    switch (op.type) {
    case OpType::FILTER:
        return MapExpression(As<exec::FilterTemplate>(op).filter, left);
    case OpType::PROJECTION:
        return MapExpressions(As<exec::ProjectionTemplate>(op).projections, left);
    case OpType::AGGREGATE: {
        auto &t = As<exec::AggregateTemplate>(op);
        TRYV(MapExpressions(t.group_keys, left));
        for (auto &agg : t.aggregates) {
            TRYV(MapExpressions(agg.arguments, left));
        }
        return Ok();
    }
    case OpType::ORDER_BY:
        return MapSortKeys(As<exec::SortTemplate>(op).sort_keys, left);
    case OpType::TOP_N:
        return MapSortKeys(As<exec::TopNTemplate>(op).sort_keys, left);
    case OpType::LIMIT:
        return Ok();
    case OpType::EXPAND:
        for (auto &list : As<exec::ExpandTemplate>(op).projections) {
            TRYV(MapExpressions(list, left));
        }
        return Ok();
    case OpType::WINDOW:
        for (auto &f : As<exec::WindowTemplate>(op).functions) {
            TRYV(MapExpressions(f.arguments, left));
            TRYV(MapExpressions(f.partitions, left));
            TRYV(MapSortKeys(f.orders, left));
        }
        return Ok();
    case OpType::JOIN: {
        auto &t = As<exec::JoinTemplate>(op);
        for (auto &k : t.left_keys) {
            TRY(k, left(k));
        }
        for (auto &k : t.right_keys) {
            TRY(k, right(k));
        }
        if (t.has_residual) {
            TRYV(MapExpression(t.residual, combined));
        }
        return Ok();
    }
    case OpType::DYNAMIC_FILTER_BUILD: {
        auto &t = As<exec::DynamicFilterBuildTemplate>(op);
        TRY(t.column, left(t.column));
        return Ok();
    }
    case OpType::INVALID:
        break;
    }
    return Error("MapReferences: unknown operator type.", ErrorKind::InvalidInput);
}

Result<std::shared_ptr<exec::OperatorTemplate>> MappedCopy(const exec::OperatorTemplate &op,
        const ReferenceMap &left, const ReferenceMap &right, const ReferenceMap &combined) {
    TRY(auto copy, CopyTemplate(op));
    TRYV(MapReferences(*copy, left, right, combined));
    return copy;
}

} // namespace plume::plan
