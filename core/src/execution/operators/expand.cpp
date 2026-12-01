#include "plume/execution/operators/expand.hpp"

#include "plume/execution/operators/projection.hpp"
#include "plume/expression/expression_builder.hpp"

#include "duckdb/common/serializer/serializer.hpp"

namespace plume::exec {

using duckdb::DataChunk;
using duckdb::LogicalType;
using duckdb::unique_ptr;

bool ExpandTemplate::Equals(const OperatorTemplate &other) const {
    if (other.type != type) return false;
    auto &o = static_cast<const ExpandTemplate &>(other);
    if (projections.size() != o.projections.size()) return false;
    for (size_t i = 0; i < projections.size(); i++) {
        if (projections[i].size() != o.projections[i].size()) return false;
        for (size_t j = 0; j < projections[i].size(); j++) {
            if (!projections[i][j].Equals(o.projections[i][j])) return false;
        }
    }
    return true;
}

void ExpandTemplate::Serialize(duckdb::Serializer &s) const {
    // flattened: the length of each list, then all lists' expressions
    std::vector<expr::ExprNode> flat;
    s.WriteList(101, "lengths", projections.size(), [&](duckdb::Serializer::List &list, duckdb::idx_t i) {
        list.WriteElement(static_cast<uint32_t>(projections[i].size()));
        flat.insert(flat.end(), projections[i].begin(), projections[i].end());
    });
    s.WriteList(102, "expressions", flat.size(), [&](duckdb::Serializer::List &list, duckdb::idx_t i) {
        list.WriteElement(flat[i]);
    });
}

ExpandOperator::ExpandOperator(std::vector<duckdb::vector<unique_ptr<duckdb::Expression>>> expressions,
        duckdb::vector<LogicalType> output_types, memory::Allocator &alloc)
    : Operator(std::move(output_types)), expressions_(std::move(expressions)), alloc_(alloc) {
    for (auto &list : expressions_) {
        auto executor = std::make_unique<duckdb::ExpressionExecutor>();
        for (auto &e : list) {
            executor->AddExpression(*e);
        }
        executors_.push_back(std::move(executor));
    }
}

Result<void> ExpandOperator::Push(std::unique_ptr<DataChunk> chunk) {
    PLUME_TRACE_OP(trace::Phase::PUSH);
    if (chunk->size() == 0) {
        return Ok();
    }
    for (auto &executor : executors_) {
        auto result = std::make_unique<DataChunk>();
        result->Initialize(alloc_.Get(), output_types_);
        TRYV(TryCatch([&] { executor->Execute(*chunk, *result); }));
        TRYV(next_->Push(std::move(result)));
    }
    return Ok();
}

Result<void> ExpandOperator::Finish() {
    PLUME_TRACE_OP(trace::Phase::FINISH);
    return next_->Finish();
}

Result<std::unique_ptr<Operator>> BuildExpandTemplate(std::shared_ptr<ExpandTemplate> templ, memory::Allocator &alloc) {
    if (templ->projections.empty()) {
        return Error("Plume: EXPAND without projections", ErrorKind::InvalidInput);
    }
    std::vector<duckdb::vector<unique_ptr<duckdb::Expression>>> exprs;
    duckdb::vector<LogicalType> out_types;
    for (auto &list : templ->projections) {
        duckdb::vector<unique_ptr<duckdb::Expression>> built_list;
        for (size_t i = 0; i < list.size(); i++) {
            TRY(auto built, expr::BuildExpression(list[i]));
            if (exprs.empty()) {
                out_types.push_back(built->GetReturnType());
            } else if (i >= out_types.size() || built->GetReturnType() != out_types[i]) {
                return Error("Plume: EXPAND projection lists differ in their types", ErrorKind::InvalidInput);
            }
            built_list.push_back(std::move(built));
        }
        if (built_list.size() != out_types.size()) {
            return Error("Plume: EXPAND projection lists differ in their length", ErrorKind::InvalidInput);
        }
        exprs.push_back(std::move(built_list));
    }
    return std::unique_ptr<Operator>(std::make_unique<ExpandOperator>(std::move(exprs), std::move(out_types), alloc));
}

Schema ExpandSchema(const ExpandTemplate &templ, const Schema &input_schema) {
    Schema out = ProjectionSchema(templ.projections[0], input_schema);
    for (auto &col : out.columns) {
        col.nullable = true;
    }
    return out;
}

} // namespace plume::exec
