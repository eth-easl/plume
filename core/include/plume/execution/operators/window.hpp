#pragma once

#include "plume/common/result.hpp"
#include "plume/execution/operator.hpp"
#include "plume/execution/operators/sort.hpp"
#include "plume/expression/expression.hpp"
#include "plume/memory/allocator.hpp"

#include <memory>
#include <string>
#include <vector>

namespace plume::exec {

enum class WindowFunctionKind : uint8_t {
    AGGREGATE = 0,
    ROW_NUMBER = 1,
    RANK = 2,
    DENSE_RANK = 3,
};

const char *WindowFunctionKindName(WindowFunctionKind k);

// The rows of its partition an aggregate window function aggregates over.
enum class WindowFrame : uint8_t {
    PARTITION = 0,        // the whole partition
    ROWS_TO_CURRENT = 1,  // ROWS BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW
    RANGE_TO_CURRENT = 2, // RANGE BETWEEN UNBOUNDED PRECEDING AND CURRENT ROW (incl. the row's peers)
};

const char *WindowFrameName(WindowFrame f);

struct WindowFunctionSpec {
    WindowFunctionKind kind = WindowFunctionKind::AGGREGATE;
    std::string func_name; // aggregate name (AGGREGATE only)
    ColumnType return_type;
    std::vector<expr::ExprNode> arguments;  // aggregate arguments
    std::vector<expr::ExprNode> partitions; // PARTITION BY
    std::vector<SortKey> orders;            // ORDER BY
    WindowFrame frame = WindowFrame::PARTITION;

    bool Equals(const WindowFunctionSpec &other) const;
    void Serialize(duckdb::Serializer &s) const;
    static WindowFunctionSpec Deserialize(duckdb::Deserializer &d);
};

// Appends one column per window function to its input rows.
struct WindowTemplate : OperatorTemplate {
    std::vector<WindowFunctionSpec> functions;

    WindowTemplate() : OperatorTemplate(OpType::WINDOW) {}
    explicit WindowTemplate(std::vector<WindowFunctionSpec> functions)
        : OperatorTemplate(OpType::WINDOW), functions(std::move(functions)) {}

    bool Equals(const OperatorTemplate &other) const override;
    void Serialize(duckdb::Serializer &s) const override;
    Schema SchemaAfter(Schema s) const override;
    std::string ToString(const Schema *s = nullptr) const override;
};

class WindowOperator : public Operator {
public:
    struct FunctionImpl;

    WindowOperator(std::vector<std::unique_ptr<FunctionImpl>> functions, duckdb::vector<duckdb::LogicalType> output_types,
                   memory::Allocator &alloc);
    ~WindowOperator() override;

    Result<void> Push(std::unique_ptr<duckdb::DataChunk> chunk) override;
    Result<void> Finish() override;

private:
    // Computes function `f` into `results` (one vector per buffered chunk).
    Result<void> Compute(FunctionImpl &f, std::vector<std::unique_ptr<duckdb::Vector>> &results);

    std::vector<std::unique_ptr<FunctionImpl>> functions_;
    memory::Allocator alloc_;
    ChunkList buffered_;
};

Result<std::unique_ptr<Operator>> BuildWindowTemplate(std::shared_ptr<WindowTemplate> templ,
    duckdb::vector<duckdb::LogicalType> col_types, memory::Allocator &alloc);

} // namespace plume::exec
