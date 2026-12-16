#include "plume/execution/operators/window.hpp"

#include "plume/execution/group_table.hpp"
#include "plume/expression/expression_builder.hpp"
#include "plume/expression/function_registry.hpp"

#include "duckdb/common/serializer/deserializer.hpp"
#include "duckdb/common/serializer/serializer.hpp"
#include "duckdb/common/types/vector.hpp"
#include "duckdb/common/vector/flat_vector.hpp"
#include "duckdb/common/vector_operations/vector_operations.hpp"
#include "duckdb/execution/expression_executor.hpp"
#include "duckdb/function/aggregate_function.hpp"
#include "duckdb/function/aggregate_state.hpp"
#include "duckdb/storage/arena_allocator.hpp"

#include <algorithm>
#include <cstring>
#include <numeric>

namespace plume::exec {

using duckdb::AggregateFinalizeInputData;
using duckdb::AggregateInputData;
using duckdb::AggregateStateInput;
using duckdb::data_ptr_t;
using duckdb::DataChunk;
using duckdb::FlatVector;
using duckdb::idx_t;
using duckdb::LogicalType;
using duckdb::unique_ptr;
using duckdb::Value;
using duckdb::Vector;

const char *WindowFunctionKindName(WindowFunctionKind k) {
    switch (k) {
        case WindowFunctionKind::AGGREGATE:  return "aggregate";
        case WindowFunctionKind::ROW_NUMBER: return "row_number";
        case WindowFunctionKind::RANK:       return "rank";
        case WindowFunctionKind::DENSE_RANK: return "dense_rank";
    }
    return "?";
}

const char *WindowFrameName(WindowFrame f) {
    switch (f) {
        case WindowFrame::PARTITION:        return "partition";
        case WindowFrame::ROWS_TO_CURRENT:  return "rows_to_current";
        case WindowFrame::RANGE_TO_CURRENT: return "range_to_current";
    }
    return "?";
}

//===----------------------------------------------------------------------===//
// WindowFunctionSpec
//===----------------------------------------------------------------------===//

namespace {

bool ExprListEquals(const std::vector<expr::ExprNode> &a, const std::vector<expr::ExprNode> &b) {
    if (a.size() != b.size()) return false;
    for (size_t i = 0; i < a.size(); i++) {
        if (!a[i].Equals(b[i])) return false;
    }
    return true;
}

} // namespace

bool WindowFunctionSpec::Equals(const WindowFunctionSpec &other) const {
    if (kind != other.kind || func_name != other.func_name || !(return_type == other.return_type) ||
        frame != other.frame || orders.size() != other.orders.size()) {
        return false;
    }
    for (size_t i = 0; i < orders.size(); i++) {
        if (!orders[i].Equals(other.orders[i])) return false;
    }
    return ExprListEquals(arguments, other.arguments) && ExprListEquals(partitions, other.partitions);
}

void WindowFunctionSpec::Serialize(duckdb::Serializer &s) const {
    s.WriteProperty(100, "kind", static_cast<uint8_t>(kind));
    s.WriteProperty(101, "func_name", func_name);
    s.WriteProperty(102, "return_type", return_type);
    s.WriteList(103, "arguments", arguments.size(), [&](duckdb::Serializer::List &list, idx_t i) {
        list.WriteElement(arguments[i]);
    });
    s.WriteList(104, "partitions", partitions.size(), [&](duckdb::Serializer::List &list, idx_t i) {
        list.WriteElement(partitions[i]);
    });
    s.WriteList(105, "orders", orders.size(), [&](duckdb::Serializer::List &list, idx_t i) {
        list.WriteElement(orders[i]);
    });
    s.WriteProperty(106, "frame", static_cast<uint8_t>(frame));
}

WindowFunctionSpec WindowFunctionSpec::Deserialize(duckdb::Deserializer &d) {
    WindowFunctionSpec spec;
    spec.kind = static_cast<WindowFunctionKind>(d.ReadProperty<uint8_t>(100, "kind"));
    spec.func_name = d.ReadProperty<std::string>(101, "func_name");
    spec.return_type = d.ReadProperty<ColumnType>(102, "return_type");
    d.ReadList(103, "arguments", [&](duckdb::Deserializer::List &list, idx_t) {
        spec.arguments.push_back(list.ReadElement<expr::ExprNode>());
    });
    d.ReadList(104, "partitions", [&](duckdb::Deserializer::List &list, idx_t) {
        spec.partitions.push_back(list.ReadElement<expr::ExprNode>());
    });
    d.ReadList(105, "orders", [&](duckdb::Deserializer::List &list, idx_t) {
        spec.orders.push_back(list.ReadElement<SortKey>());
    });
    spec.frame = static_cast<WindowFrame>(d.ReadProperty<uint8_t>(106, "frame"));
    return spec;
}

//===----------------------------------------------------------------------===//
// WindowTemplate
//===----------------------------------------------------------------------===//

bool WindowTemplate::Equals(const OperatorTemplate &other) const {
    if (other.type != type) return false;
    auto &o = static_cast<const WindowTemplate &>(other);
    if (functions.size() != o.functions.size()) return false;
    for (size_t i = 0; i < functions.size(); i++) {
        if (!functions[i].Equals(o.functions[i])) return false;
    }
    return true;
}

void WindowTemplate::Serialize(duckdb::Serializer &s) const {
    s.WriteList(101, "functions", functions.size(), [&](duckdb::Serializer::List &list, idx_t i) {
        list.WriteElement(functions[i]);
    });
}

Schema WindowTemplate::SchemaAfter(Schema s) const {
    s.columns.reserve(s.columns.size() + functions.size());
    for (size_t i = 0; i < functions.size(); i++) {
        const auto &f = functions[i];
        Column col;
        col.name = f.kind == WindowFunctionKind::AGGREGATE ? f.func_name : "window" + std::to_string(i);
        col.type = f.return_type;
        col.nullable = true;
        s.columns.push_back(std::move(col));
    }
    return s;
}

std::string WindowTemplate::ToString(const Schema *s) const {
    std::string f_str;
    for (size_t i = 0; i < functions.size(); i++) {
        if (i) f_str += ", ";
        const auto& f = functions[i];
        f_str += f.kind == exec::WindowFunctionKind::AGGREGATE ? f.func_name : WindowFunctionKindName(f.kind);
        f_str += "(" + expr::FormatExprList(f.arguments, s) + ") over (partition by: [" + 
                 expr::FormatExprList(f.partitions, s) + "] order by: [";
        for (size_t k = 0; k < f.orders.size(); k++) {
            if (k) f_str += ", ";
            f_str += f.orders[k].ToString(s);
        }
        f_str += "] frame: ";
        f_str += WindowFrameName(f.frame);
        f_str += ")";
    }

    return "WINDOW { functions: [" + f_str + "] }";
}

//===----------------------------------------------------------------------===//
// WindowOperator
//===----------------------------------------------------------------------===//

struct WindowOperator::FunctionImpl {
    WindowFunctionKind kind = WindowFunctionKind::AGGREGATE;
    WindowFrame frame = WindowFrame::PARTITION;
    LogicalType return_type;

    duckdb::vector<unique_ptr<duckdb::Expression>> partitions;
    duckdb::vector<unique_ptr<duckdb::Expression>> order_exprs;
    std::vector<SortOrder> orders;
    std::vector<NullOrder> null_orders;
    duckdb::vector<unique_ptr<duckdb::Expression>> args;

    // AGGREGATE only
    std::unique_ptr<duckdb::BoundAggregateFunction> function;
    duckdb::unique_ptr<duckdb::FunctionData> bind_data;
};

namespace {

int CompareCell(const Value &a, const Value &b, SortOrder order, NullOrder null_order) {
    const bool an = a.IsNull();
    const bool bn = b.IsNull();
    if (an && bn) {
        return 0;
    }
    if (an) {
        return null_order == NullOrder::NULLS_FIRST ? -1 : 1;
    }
    if (bn) {
        return null_order == NullOrder::NULLS_FIRST ? 1 : -1;
    }
    if (a < b) {
        return order == SortOrder::ASCENDING ? -1 : 1;
    }
    if (b < a) {
        return order == SortOrder::ASCENDING ? 1 : -1;
    }
    return 0;
}

duckdb::vector<LogicalType> ExprTypes(const duckdb::vector<unique_ptr<duckdb::Expression>> &exprs) {
    duckdb::vector<LogicalType> types;
    for (auto &e : exprs) {
        types.push_back(e->GetReturnType());
    }
    return types;
}

// Evaluates `exprs` over every chunk (one result chunk per input chunk).
std::vector<std::unique_ptr<DataChunk>> EvaluateAll(const duckdb::vector<unique_ptr<duckdb::Expression>> &exprs,
                                                    const ChunkList &chunks, memory::Allocator &alloc) {
    std::vector<std::unique_ptr<DataChunk>> out;
    if (exprs.empty()) {
        return out;
    }
    duckdb::ExpressionExecutor executor;
    for (auto &e : exprs) {
        executor.AddExpression(*e);
    }
    const auto types = ExprTypes(exprs);
    for (auto &chunk : chunks) {
        auto result = std::make_unique<DataChunk>();
        result->Initialize(alloc.Get(), types, std::max<idx_t>(chunk->size(), 1));
        executor.Execute(*chunk, *result);
        out.push_back(std::move(result));
    }
    return out;
}

} // namespace

WindowOperator::WindowOperator(std::vector<std::unique_ptr<FunctionImpl>> functions,
                               duckdb::vector<LogicalType> output_types, memory::Allocator &alloc)
    : Operator(std::move(output_types)), functions_(std::move(functions)), alloc_(alloc) {}

WindowOperator::~WindowOperator() = default;

Result<void> WindowOperator::Push(std::unique_ptr<DataChunk> chunk) {
    PLUME_TRACE_OP(trace::Phase::PUSH);
    const idx_t n = chunk->size();
    if (n == 0) {
        return Ok();
    }
    if (n <= STANDARD_VECTOR_SIZE) {
        buffered_.push_back(std::move(chunk));
        return Ok();
    }
    // Keep chunks at most a vector large (the partition hash table works a vector at a time).
    for (idx_t off = 0; off < n; off += STANDARD_VECTOR_SIZE) {
        const idx_t len = std::min<idx_t>(STANDARD_VECTOR_SIZE, n - off);
        auto part = std::make_unique<DataChunk>();
        part->Initialize(alloc_.Get(), chunk->GetTypes());
        for (idx_t c = 0; c < chunk->ColumnCount(); c++) {
            duckdb::VectorOperations::Copy(chunk->data[c], part->data[c], off + len, off, 0);
        }
        part->SetChildCardinality(len);
        buffered_.push_back(std::move(part));
    }
    return Ok();
}

Result<void> WindowOperator::Compute(FunctionImpl &f, std::vector<std::unique_ptr<Vector>> &results) {
    const idx_t n_chunks = buffered_.size();
    std::vector<idx_t> base(n_chunks + 1, 0);
    for (idx_t c = 0; c < n_chunks; c++) {
        base[c + 1] = base[c] + buffered_[c]->size();
    }
    const idx_t total = base[n_chunks];
    std::vector<uint32_t> chunk_of(total);
    for (idx_t c = 0; c < n_chunks; c++) {
        std::fill(chunk_of.begin() + static_cast<std::ptrdiff_t>(base[c]),
                  chunk_of.begin() + static_cast<std::ptrdiff_t>(base[c + 1]), static_cast<uint32_t>(c));
    }
    auto offset_of = [&](idx_t row) { return row - base[chunk_of[row]]; };

    results.clear();
    for (idx_t c = 0; c < n_chunks; c++) {
        results.push_back(std::make_unique<Vector>(f.return_type, buffered_[c]->size()));
    }

    // Partition id of every row.
    std::vector<uint64_t> pid(total, 0);
    uint64_t n_parts = total > 0 ? 1 : 0;
    if (!f.partitions.empty()) {
        const auto key_types = ExprTypes(f.partitions);
        for (auto &t : key_types) {
            if (!GroupTable::SupportsType(t)) {
                return Error("Plume: window PARTITION BY over type '" + t.ToString() + "' is not supported",
                             ErrorKind::NotImplemented);
            }
        }
        GroupTable table(key_types, sizeof(uint64_t), alloc_);
        auto keys = EvaluateAll(f.partitions, buffered_, alloc_);
        std::vector<data_ptr_t> payloads(STANDARD_VECTOR_SIZE);
        duckdb::SelectionVector new_groups(STANDARD_VECTOR_SIZE);
        n_parts = 0;
        for (idx_t c = 0; c < n_chunks; c++) {
            const idx_t count = buffered_[c]->size();
            Vector hashes(LogicalType::HASH, count);
            table.Hash(*keys[c], hashes, count);
            const idx_t n_new = table.FindOrCreate(*keys[c], hashes, count, payloads.data(), new_groups);
            for (idx_t i = 0; i < n_new; i++) {
                const uint64_t id = n_parts++;
                std::memcpy(payloads[new_groups.get_index(i)], &id, sizeof(id));
            }
            for (idx_t i = 0; i < count; i++) {
                std::memcpy(&pid[base[c] + i], payloads[i], sizeof(uint64_t));
            }
        }
    }

    // The rows ordered by (partition, ORDER BY keys) if the function needs an order.
    std::vector<std::vector<Value>> order_keys;
    std::vector<idx_t> perm;
    const bool needs_order = f.kind != WindowFunctionKind::AGGREGATE || f.frame != WindowFrame::PARTITION;
    auto peers = [&](idx_t a, idx_t b) {
        if (pid[a] != pid[b]) {
            return false;
        }
        for (idx_t k = 0; k < f.orders.size(); k++) {
            if (CompareCell(order_keys[a][k], order_keys[b][k], f.orders[k], f.null_orders[k]) != 0) {
                return false;
            }
        }
        return true;
    };
    if (needs_order) {
        order_keys.resize(total);
        auto keys = EvaluateAll(f.order_exprs, buffered_, alloc_);
        for (idx_t c = 0; c < keys.size(); c++) {
            const idx_t count = buffered_[c]->size();
            for (idx_t i = 0; i < count; i++) {
                auto &row = order_keys[base[c] + i];
                row.reserve(f.order_exprs.size());
                for (idx_t k = 0; k < f.order_exprs.size(); k++) {
                    row.push_back(keys[c]->GetValue(k, i));
                }
            }
        }
        perm.resize(total);
        std::iota(perm.begin(), perm.end(), idx_t(0));
        std::stable_sort(perm.begin(), perm.end(), [&](idx_t a, idx_t b) {
            if (pid[a] != pid[b]) {
                return pid[a] < pid[b];
            }
            for (idx_t k = 0; k < f.orders.size(); k++) {
                int cmp = CompareCell(order_keys[a][k], order_keys[b][k], f.orders[k], f.null_orders[k]);
                if (cmp != 0) {
                    return cmp < 0;
                }
            }
            return false;
        });
    }

    if (f.kind != WindowFunctionKind::AGGREGATE) {
        int64_t pos = 0, rank = 0, dense = 0;
        for (idx_t i = 0; i < total; i++) {
            const idx_t r = perm[i];
            const bool new_partition = i == 0 || pid[r] != pid[perm[i - 1]];
            if (new_partition) {
                pos = rank = dense = 0;
            }
            pos++;
            if (new_partition || !peers(perm[i - 1], r)) {
                rank = pos;
                dense++;
            }
            const int64_t value = f.kind == WindowFunctionKind::ROW_NUMBER ? pos
                                  : f.kind == WindowFunctionKind::RANK     ? rank
                                                                           : dense;
            FlatVector::GetDataMutable<int64_t>(*results[chunk_of[r]])[offset_of(r)] = value;
        }
        for (idx_t c = 0; c < n_chunks; c++) {
            FlatVector::SetSize(*results[c], buffered_[c]->size());
        }
        return Ok();
    }

    // Aggregates: one state per partition.
    auto &func = *f.function;
    duckdb::ArenaAllocator arena(alloc_.Get());
    const idx_t state_size = duckdb::AlignValue<idx_t>(func.GetStateSize(f.bind_data.get()), 8);
    std::vector<data_ptr_t> states(n_parts);
    for (uint64_t p = 0; p < n_parts; p++) {
        states[p] = arena.AllocateAligned(std::max<idx_t>(state_size, 8));
    }
    if (n_parts > 0) {
        AggregateStateInput state_input(func, f.bind_data.get());
        func.GetStateInitCallback()(state_input, states.data(), n_parts);
    }
    auto args = EvaluateAll(f.args, buffered_, alloc_);
    const idx_t n_args = f.args.size();
    AggregateInputData aggr_input(func, f.bind_data.get(), arena);
    AggregateFinalizeInputData finalize_input(func, f.bind_data.get(), arena);

    if (f.frame == WindowFrame::PARTITION) {
        for (idx_t c = 0; c < n_chunks; c++) {
            const idx_t count = buffered_[c]->size();
            Vector state_vec(LogicalType::POINTER, count);
            auto sptr = FlatVector::GetDataMutable<data_ptr_t>(state_vec);
            for (idx_t i = 0; i < count; i++) {
                sptr[i] = states[pid[base[c] + i]];
            }
            FlatVector::SetSize(state_vec, count);
            Vector *inputs = n_args ? args[c]->data.data() : nullptr;
            TRYV(TryCatch([&] { func.GetStateUpdateCallback()(inputs, aggr_input, n_args, state_vec, count); }));
        }
        Vector finalized(f.return_type, std::max<idx_t>(n_parts, 1));
        for (idx_t g0 = 0; g0 < n_parts; g0 += STANDARD_VECTOR_SIZE) {
            const idx_t batch = std::min<idx_t>(STANDARD_VECTOR_SIZE, n_parts - g0);
            Vector state_vec(LogicalType::POINTER, batch);
            auto sptr = FlatVector::GetDataMutable<data_ptr_t>(state_vec);
            for (idx_t i = 0; i < batch; i++) {
                sptr[i] = states[g0 + i];
            }
            FlatVector::SetSize(state_vec, batch);
            TRYV(TryCatch([&] { func.GetStateFinalizeCallback()(state_vec, finalize_input, finalized, batch, g0); }));
        }
        FlatVector::SetSize(finalized, n_parts);
        for (idx_t c = 0; c < n_chunks; c++) {
            const idx_t count = buffered_[c]->size();
            duckdb::SelectionVector sel(count);
            for (idx_t i = 0; i < count; i++) {
                sel.set_index(i, static_cast<idx_t>(pid[base[c] + i]));
            }
            duckdb::VectorOperations::Copy(finalized, *results[c], sel, count, 0, 0);
            FlatVector::SetSize(*results[c], count);
        }
    } else {
        // Running frames: add the rows (a peer group at a time for RANGE) in order, finalizing the
        // partition's state into each row.
        duckdb::SelectionVector one(1);
        Vector state_vec(LogicalType::POINTER, 1);
        for (idx_t i = 0; i < total;) {
            idx_t j = i + 1;
            if (f.frame == WindowFrame::RANGE_TO_CURRENT) {
                while (j < total && peers(perm[i], perm[j])) {
                    j++;
                }
            }
            for (idx_t k = i; k < j; k++) {
                const idx_t r = perm[k];
                one.set_index(0, offset_of(r));
                duckdb::vector<Vector> inputs;
                inputs.reserve(n_args);
                for (idx_t a = 0; a < n_args; a++) {
                    inputs.emplace_back(args[chunk_of[r]]->data[a], one, 1);
                }
                FlatVector::GetDataMutable<data_ptr_t>(state_vec)[0] = states[pid[r]];
                FlatVector::SetSize(state_vec, 1);
                TRYV(TryCatch([&] {
                    func.GetStateUpdateCallback()(n_args ? inputs.data() : nullptr, aggr_input, n_args, state_vec, 1);
                }));
            }
            for (idx_t k = i; k < j; k++) {
                const idx_t r = perm[k];
                FlatVector::GetDataMutable<data_ptr_t>(state_vec)[0] = states[pid[r]];
                FlatVector::SetSize(state_vec, 1);
                TRYV(TryCatch([&] {
                    func.GetStateFinalizeCallback()(state_vec, finalize_input, *results[chunk_of[r]], 1, offset_of(r));
                }));
            }
            i = j;
        }
        for (idx_t c = 0; c < n_chunks; c++) {
            FlatVector::SetSize(*results[c], buffered_[c]->size());
        }
    }

    if (func.HasStateDestructorCallback()) {
        for (idx_t g0 = 0; g0 < n_parts; g0 += STANDARD_VECTOR_SIZE) {
            const idx_t batch = std::min<idx_t>(STANDARD_VECTOR_SIZE, n_parts - g0);
            Vector state_vec(LogicalType::POINTER, batch);
            auto sptr = FlatVector::GetDataMutable<data_ptr_t>(state_vec);
            for (idx_t i = 0; i < batch; i++) {
                sptr[i] = states[g0 + i];
            }
            FlatVector::SetSize(state_vec, batch);
            func.GetStateDestructorCallback()(state_vec, aggr_input, batch);
        }
    }
    return Ok();
}

Result<void> WindowOperator::Finish() {
    PLUME_TRACE_OP(trace::Phase::FINISH);
    std::vector<std::vector<std::unique_ptr<Vector>>> results(functions_.size());
    for (size_t f = 0; f < functions_.size(); f++) {
        TRYV(TryCatch([&]() -> Result<void> { return Compute(*functions_[f], results[f]); }));
    }

    for (idx_t c = 0; c < buffered_.size(); c++) {
        auto &in = *buffered_[c];
        auto out = std::make_unique<DataChunk>();
        out->InitializeEmpty(output_types_);
        for (idx_t col = 0; col < in.ColumnCount(); col++) {
            out->data[col].Reference(in.data[col]);
        }
        for (size_t f = 0; f < functions_.size(); f++) {
            out->data[in.ColumnCount() + f].Reference(*results[f][c]);
        }
        out->SetChildCardinality(in.size());
        TRYV(next_->Push(std::move(out)));
    }
    buffered_.clear();
    return next_->Finish();
}

//===----------------------------------------------------------------------===//
// Build / schema
//===----------------------------------------------------------------------===//

Result<std::unique_ptr<Operator>> BuildWindowTemplate(std::shared_ptr<WindowTemplate> templ,
        duckdb::vector<LogicalType> col_types, memory::Allocator &alloc) {
    std::vector<std::unique_ptr<WindowOperator::FunctionImpl>> functions;
    duckdb::vector<LogicalType> out_types = col_types;
    for (auto &spec : templ->functions) {
        auto impl = std::make_unique<WindowOperator::FunctionImpl>();
        impl->kind = spec.kind;
        impl->frame = spec.frame;
        impl->return_type = ToLogicalType(spec.return_type);
        for (auto &p : spec.partitions) {
            TRY(auto e, expr::BuildExpression(p));
            impl->partitions.push_back(std::move(e));
        }
        for (auto &o : spec.orders) {
            TRY(auto e, expr::BuildExpression(o.expr));
            impl->order_exprs.push_back(std::move(e));
            impl->orders.push_back(o.order);
            impl->null_orders.push_back(o.null_order);
        }
        std::vector<LogicalType> arg_types;
        for (auto &a : spec.arguments) {
            TRY(auto e, expr::BuildExpression(a));
            arg_types.push_back(e->GetReturnType());
            impl->args.push_back(std::move(e));
        }
        if (spec.kind == WindowFunctionKind::AGGREGATE) {
            TRY(auto resolved, expr::ResolveAggregateFunction(spec.func_name, arg_types));
            impl->function = std::make_unique<duckdb::BoundAggregateFunction>(std::move(resolved.function));
            impl->bind_data = std::move(resolved.bind_data);
        }
        out_types.push_back(impl->return_type);
        functions.push_back(std::move(impl));
    }
    return std::unique_ptr<Operator>(std::make_unique<WindowOperator>(std::move(functions), std::move(out_types), alloc));
}

} // namespace plume::exec
