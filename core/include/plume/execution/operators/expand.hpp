#pragma once

#include "plume/common/result.hpp"
#include "plume/execution/operator.hpp"
#include "plume/expression/expression.hpp"
#include "plume/memory/allocator.hpp"

#include "duckdb/execution/expression_executor.hpp"

#include <memory>
#include <vector>

namespace plume::exec {

// Emits every input row once per projection list (e.g. once per grouping set of a ROLLUP, with the
// keys the set doesn't group on replaced by NULL).
struct ExpandTemplate : OperatorTemplate {
    std::vector<std::vector<expr::ExprNode>> projections;

    ExpandTemplate() : OperatorTemplate(OpType::EXPAND) {}
    explicit ExpandTemplate(std::vector<std::vector<expr::ExprNode>> projections)
        : OperatorTemplate(OpType::EXPAND), projections(std::move(projections)) {}

    bool Equals(const OperatorTemplate &other) const override;
    void Serialize(duckdb::Serializer &s) const override;
    Schema SchemaAfter(Schema s) const override;
    std::string ToString(const Schema *s = nullptr) const override;
};

class ExpandOperator : public Operator {
public:
    ExpandOperator(std::vector<duckdb::vector<duckdb::unique_ptr<duckdb::Expression>>> expressions,
                   duckdb::vector<duckdb::LogicalType> output_types, memory::Allocator &alloc);

    Result<void> Push(std::unique_ptr<duckdb::DataChunk> chunk) override;
    Result<void> Finish() override;

private:
    std::vector<duckdb::vector<duckdb::unique_ptr<duckdb::Expression>>> expressions_;
    std::vector<std::unique_ptr<duckdb::ExpressionExecutor>> executors_;
    memory::Allocator alloc_;
};

Result<std::unique_ptr<Operator>> BuildExpandTemplate(std::shared_ptr<ExpandTemplate> templ, memory::Allocator &alloc);

} // namespace plume::exec
