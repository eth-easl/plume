#include "block_stats.hpp"

#include "plume/common/trace.hpp"
#include "plume/common/types.hpp"
#include "plume/memory/adapter.hpp"
#include "plume/memory/block.hpp"

#include "duckdb/common/types/hash.hpp"
#include "duckdb/common/types/string_type.hpp"

#include <chrono>
#include <cstdio>
#include <cstring>
#include <vector>
#include <fstream>
#include <iostream>
#include <string_view>
#include <unordered_set>

namespace plume::ubench {

namespace {

using duckdb::string_t;

uint64_t ValidityBytes(uint64_t rows) { return (rows + 63) / 64 * 8; }

uint32_t MinIndexWidth(uint64_t distinct) {
    // +1: a NULL sentinel entry
    return distinct + 1 <= 256 ? 1 : distinct + 1 <= 65536 ? 2 : 4;
}

const char *TypeName(uint8_t id) {
    switch (static_cast<TypeId>(id)) {
    case TypeId::BOOLEAN: return "BOOLEAN";
    case TypeId::INT32: return "INT32";
    case TypeId::INT64: return "INT64";
    case TypeId::FLOAT: return "FLOAT";
    case TypeId::DOUBLE: return "DOUBLE";
    case TypeId::VARCHAR: return "VARCHAR";
    case TypeId::DECIMAL: return "DECIMAL";
    case TypeId::DATE: return "DATE";
    case TypeId::TIME: return "TIME";
    case TypeId::HUGEINT: return "HUGEINT";
    case TypeId::INT8: return "INT8";
    case TypeId::INT16: return "INT16";
    }
    return "?";
}

const char *VectorTypeName(uint8_t t) {
    // duckdb::VectorType values
    switch (t) {
    case 0: return "FLAT";
    case 1: return "FSST";
    case 2: return "CONSTANT";
    case 3: return "DICTIONARY";
    case 4: return "SEQUENCE";
    default: return "OTHER";
    }
}

bool IsValid(const duckdb::validity_t *mask, uint64_t row) {
    return !mask || (mask[row / 64] >> (row % 64)) & 1;
}


uint64_t NowNs() {
    return static_cast<uint64_t>(
        std::chrono::duration_cast<std::chrono::nanoseconds>(std::chrono::steady_clock::now().time_since_epoch())
            .count());
}

// Scratch buffers reused across columns (the timings measure the work, not the allocations).
struct Scratch {
    std::vector<uint8_t> flat;
    std::vector<uint8_t> heap;
    std::vector<uint32_t> indices;
    std::vector<uint8_t> dict;        // fixed-width dictionary values
    std::vector<string_t> dict_strs;  // VARCHAR dictionary values (referencing the block)
    std::vector<uint64_t> slots;      // open addressing: (hash high bits << 32) | (index + 1), 0 = empty
};
Scratch g_scratch;

// What the writer does today for a contiguous column: copy the data array, and the long strings'
// bodies into the heap.
void FlatCopy(const uint8_t *base, const uint8_t *data, uint64_t rows, uint32_t width, bool varchar,
              Scratch &sc) {
    std::memcpy(sc.flat.data(), data, rows * width);
    if (varchar) {
        auto *strs = reinterpret_cast<string_t *>(sc.flat.data());
        uint64_t cur = 0;
        for (uint64_t r = 0; r < rows; r++) {
            if (!strs[r].IsInlined()) {
                const auto off = reinterpret_cast<uint64_t>(strs[r].GetPointer());
                std::memcpy(sc.heap.data() + cur, base + off, strs[r].GetSize());
                cur += strs[r].GetSize();
            }
        }
    }
}

template <uint32_t W>
inline uint64_t HashFixed(const uint8_t *p) {
    if constexpr (W <= 8) {
        uint64_t v = 0;
        std::memcpy(&v, p, W);
        return duckdb::Hash(v);
    } else {
        uint64_t a, b;
        std::memcpy(&a, p, 8);
        std::memcpy(&b, p + 8, 8);
        return duckdb::CombineHash(duckdb::Hash(a), duckdb::Hash(b));
    }
}

// Dictionary-encodes rows (NULLs to a sentinel); false once more than `limit` distinct values.
template <uint32_t W>
bool EncodeFixed(const uint8_t *data, const duckdb::validity_t *mask, uint64_t rows, uint64_t limit, Scratch &sc) {
    const uint64_t cap = sc.slots.size(), m = cap - 1;
    std::fill(sc.slots.begin(), sc.slots.end(), 0);
    uint32_t n = 0;
    for (uint64_t r = 0; r < rows; r++) {
        if (!IsValid(mask, r)) {
            sc.indices[r] = UINT32_MAX;
            continue;
        }
        const uint8_t *v = data + r * W;
        const uint64_t h = HashFixed<W>(v);
        const uint64_t tag = h & 0xFFFFFFFF00000000ULL;
        for (uint64_t i = h & m;; i = (i + 1) & m) {
            const uint64_t e = sc.slots[i];
            if (e == 0) {
                if (n == limit) {
                    return false;
                }
                std::memcpy(sc.dict.data() + uint64_t(n) * W, v, W);
                sc.slots[i] = tag | (n + 1);
                sc.indices[r] = n++;
                break;
            }
            const uint32_t idx = uint32_t(e) - 1;
            if ((e & 0xFFFFFFFF00000000ULL) == tag && std::memcmp(sc.dict.data() + uint64_t(idx) * W, v, W) == 0) {
                sc.indices[r] = idx;
                break;
            }
        }
    }
    return true;
}

bool EncodeVarchar(const uint8_t *base, const uint8_t *data, const duckdb::validity_t *mask, uint64_t rows,
                   uint64_t limit, Scratch &sc) {
    const uint64_t cap = sc.slots.size(), m = cap - 1;
    std::fill(sc.slots.begin(), sc.slots.end(), 0);
    auto *strs = reinterpret_cast<const string_t *>(data);
    uint32_t n = 0;
    uint64_t heap = 0;
    for (uint64_t r = 0; r < rows; r++) {
        if (!IsValid(mask, r)) {
            sc.indices[r] = UINT32_MAX;
            continue;
        }
        const string_t &s = strs[r];
        const uint32_t len = s.GetSize();
        const char *p = s.IsInlined() ? s.GetPrefix() : reinterpret_cast<const char *>(base) +
                                                            reinterpret_cast<uint64_t>(s.GetPointer());
        const uint64_t h = duckdb::Hash(p, len);
        const uint64_t tag = h & 0xFFFFFFFF00000000ULL;
        for (uint64_t i = h & m;; i = (i + 1) & m) {
            const uint64_t e = sc.slots[i];
            if (e == 0) {
                if (n == limit) {
                    return false;
                }
                // The dictionary entry keeps the value; a long string's body goes to the heap once.
                sc.dict_strs[n] = s;
                if (!s.IsInlined()) {
                    std::memcpy(sc.heap.data() + heap, p, len);
                    heap += len;
                }
                sc.slots[i] = tag | (n + 1);
                sc.indices[r] = n++;
                break;
            }
            const uint32_t idx = uint32_t(e) - 1;
            if ((e & 0xFFFFFFFF00000000ULL) != tag) {
                continue;
            }
            const string_t &d = sc.dict_strs[idx];
            if (d.GetSize() != len) {
                continue;
            }
            const char *dp = d.IsInlined() ? d.GetPrefix() : reinterpret_cast<const char *>(base) +
                                                                 reinterpret_cast<uint64_t>(d.GetPointer());
            if (std::memcmp(dp, p, len) == 0) {
                sc.indices[r] = idx;
                break;
            }
        }
    }
    return true;
}

bool Encode(const uint8_t *base, const uint8_t *data, const duckdb::validity_t *mask, uint64_t rows, uint32_t width,
            bool varchar, uint64_t limit, Scratch &sc) {
    if (varchar) {
        return EncodeVarchar(base, data, mask, rows, limit, sc);
    }
    switch (width) {
    case 1: return EncodeFixed<1>(data, mask, rows, limit, sc);
    case 2: return EncodeFixed<2>(data, mask, rows, limit, sc);
    case 4: return EncodeFixed<4>(data, mask, rows, limit, sc);
    case 8: return EncodeFixed<8>(data, mask, rows, limit, sc);
    default: return EncodeFixed<16>(data, mask, rows, limit, sc);
    }
}

void TimeColumn(const uint8_t *base, const uint8_t *data, const duckdb::validity_t *mask, uint64_t rows,
                uint32_t width, bool varchar, uint64_t heap_bytes, ColumnBlockStats &s) {
    Scratch &sc = g_scratch;
    const uint64_t limit = std::min<uint64_t>(65535, rows / 2);
    uint64_t cap = 16;
    while (cap < 2 * (limit + 1)) {
        cap <<= 1;
    }
    sc.flat.resize(std::max<uint64_t>(sc.flat.size(), rows * width));
    sc.heap.resize(std::max<uint64_t>(sc.heap.size(), heap_bytes));
    sc.indices.resize(std::max<uint64_t>(sc.indices.size(), rows));
    sc.dict.resize(std::max<uint64_t>(sc.dict.size(), (limit + 1) * 16));
    sc.dict_strs.resize(std::max<uint64_t>(sc.dict_strs.size(), limit + 1));
    sc.slots.resize(cap);

    const uint64_t t0 = NowNs();
    FlatCopy(base, data, rows, width, varchar, sc);
    const uint64_t t1 = NowNs();
    const bool ok = Encode(base, data, mask, rows, width, varchar, limit, sc);
    const uint64_t t2 = NowNs();
    s.copy_ns += t1 - t0;
    s.encode_ns += t2 - t1;
    if (!ok) {
        s.encode_aborted_blocks++;
        s.encode_abort_ns += t2 - t1;
    }
}

Result<void> AnalyzeBlock(const uint8_t *base, size_t size, StageBlockStats &stats) {
    TRY(Schema schema, memory::ParseSchema(base, size));
    auto &h = *reinterpret_cast<const memory::BlockHeader *>(base);
    auto *descs = reinterpret_cast<const memory::ColumnDescriptor *>(base + h.schema_offset);
    const uint64_t rows = h.row_count;
    stats.blocks++;
    stats.total_bytes += h.total_size;
    for (uint32_t c = 0; c < h.column_count; c++) {
        const auto &d = descs[c];
        const auto &col = schema.columns[c];
        const uint32_t width = PhysicalWidth(col.type);
        auto &s = stats.columns[c];
        s.name = col.name;
        s.type_id = static_cast<uint8_t>(col.type.id);
        s.width = width;
        s.blocks++;
        s.rows += rows;
        if (d.flags & memory::kColDictionary) {
            // Already dictionary-encoded: account what is stored (indices + dictionary).
            const uint64_t iw = (d.flags & memory::kColIndex8) ? 1 : 2;
            uint64_t dict_heap = 0;
            if (col.type.id == TypeId::VARCHAR) {
                auto *strs = reinterpret_cast<const string_t *>(base + d.validity_offset);
                for (uint32_t i = 0; i < d.dict_size; i++) {
                    dict_heap += strs[i].IsInlined() ? 0 : strs[i].GetSize();
                }
            }
            const uint64_t stored = rows * iw + (uint64_t(d.dict_size) + 1) * width;
            s.data_bytes += stored;
            s.heap_bytes += dict_heap;
            s.dict_heap_bytes += dict_heap;
            s.distinct += d.dict_size;
            s.dict4_bytes += stored + dict_heap;
            s.dictmin_bytes += stored + dict_heap;
            s.adaptive4_bytes += stored + dict_heap;
            s.adaptivemin_bytes += stored + dict_heap;
            s.adaptive4_dict_blocks++;
            continue;
        }
        const uint64_t data = rows * width;
        const uint64_t validity = d.validity_offset != 0 ? ValidityBytes(rows) : 0;
        s.data_bytes += data;
        s.validity_bytes += validity;

        const auto *mask = d.validity_offset != 0 ? reinterpret_cast<const duckdb::validity_t *>(base + d.validity_offset)
                                                  : nullptr;
        const uint8_t *col_data = base + d.data_offset;
        uint64_t heap = 0, dict_heap = 0, distinct = 0;
        if (col.type.id == TypeId::VARCHAR) {
            // The block is not imported yet: a long string's pointer is its offset in the block.
            std::unordered_set<std::string_view> seen;
            seen.reserve(rows);
            auto *strs = reinterpret_cast<const string_t *>(col_data);
            for (uint64_t r = 0; r < rows; r++) {
                if (!IsValid(mask, r)) {
                    continue;
                }
                const string_t &str = strs[r];
                const uint32_t len = str.GetSize();
                std::string_view v;
                if (str.IsInlined()) {
                    v = std::string_view(str.GetPrefix(), len);
                } else {
                    const auto off = reinterpret_cast<uint64_t>(str.GetPointer());
                    v = std::string_view(reinterpret_cast<const char *>(base + off), len);
                    heap += len;
                }
                if (seen.insert(v).second && !str.IsInlined()) {
                    dict_heap += len;
                }
            }
            distinct = seen.size();
        } else {
            std::unordered_set<std::string_view> seen;
            seen.reserve(rows);
            for (uint64_t r = 0; r < rows; r++) {
                if (IsValid(mask, r)) {
                    seen.insert(std::string_view(reinterpret_cast<const char *>(col_data + r * width), width));
                }
            }
            distinct = seen.size();
        }
        TimeColumn(base, col_data, mask, rows, width, col.type.id == TypeId::VARCHAR, heap, s);
        s.distinct += distinct;
        s.heap_bytes += heap;
        s.dict_heap_bytes += dict_heap;

        const uint64_t flat = data + validity + heap;
        // Dictionary: indices + one value per distinct entry (+ NULL sentinel) + their heap. NULLs
        // map to the sentinel, so no validity mask is needed.
        const uint64_t dict_values = (distinct + 1) * width + dict_heap;
        const uint64_t dict4 = rows * 4 + dict_values;
        const uint64_t dictmin = rows * MinIndexWidth(distinct) + dict_values;
        s.dict4_bytes += dict4;
        s.dictmin_bytes += dictmin;
        s.adaptive4_bytes += std::min(flat, dict4);
        s.adaptivemin_bytes += std::min(flat, dictmin);
        s.adaptive4_dict_blocks += dict4 < flat ? 1 : 0;
    }
    return Ok();
}

std::string Pct(uint64_t part, uint64_t whole) {
    char buf[32];
    std::snprintf(buf, sizeof(buf), "%.1f%%", whole ? 100.0 * double(part) / double(whole) : 0.0);
    return buf;
}

std::string MiB(uint64_t bytes) {
    char buf[32];
    std::snprintf(buf, sizeof(buf), "%.2f", double(bytes) / (1024.0 * 1024.0));
    return buf;
}

} // namespace

Result<void> AnalyzeStageOutput(const PartitionedBlocks &out, StageBlockStats &stats) {
    stats.partitions = static_cast<uint32_t>(out.size());
    for (const auto &[key, blocks] : out) {
        for (const auto &b : blocks) {
            TRYV(AnalyzeBlock(b.data(), b.size(), stats));
        }
    }
    return Ok();
}

Result<void> WriteBlockStats(const std::map<int, StageBlockStats> &stats, const std::string &plan_name,
                             const std::string &prefix, bool quiet) {
    {
        std::ofstream f(prefix + ".blocks.csv");
        if (!f) {
            return Error("cannot write '" + prefix + ".blocks.csv'");
        }
        f << "plan,stage,partitions,stage_blocks,stage_bytes,column,name,type,width,blocks,rows,distinct,"
             "data_bytes,validity_bytes,heap_bytes,dict_heap_bytes,flat_bytes,dict4_bytes,dictmin_bytes,"
             "adaptive4_bytes,adaptivemin_bytes,adaptive4_dict_blocks,copy_ns,encode_ns,encode_abort_ns,"
             "encode_aborted_blocks\n";
        for (const auto &[stage, st] : stats) {
            for (const auto &[c, s] : st.columns) {
                f << plan_name << ',' << stage << ',' << st.partitions << ',' << st.blocks << ',' << st.total_bytes
                  << ',' << c << ',' << s.name << ',' << TypeName(s.type_id) << ',' << s.width << ',' << s.blocks
                  << ',' << s.rows << ',' << s.distinct << ',' << s.data_bytes << ',' << s.validity_bytes << ','
                  << s.heap_bytes << ',' << s.dict_heap_bytes << ',' << s.FlatBytes() << ',' << s.dict4_bytes << ','
                  << s.dictmin_bytes << ',' << s.adaptive4_bytes << ',' << s.adaptivemin_bytes << ','
                  << s.adaptive4_dict_blocks << ',' << s.copy_ns << ',' << s.encode_ns << ','
                  << s.encode_abort_ns << ',' << s.encode_aborted_blocks << '\n';
            }
        }
    }
    {
        std::ofstream f(prefix + ".vectors.csv");
        if (!f) {
            return Error("cannot write '" + prefix + ".vectors.csv'");
        }
        f << "plan,stage,column,vector_type,vectors,rows,dict_entries\n";
        for (const auto &v : trace::CollectOutputVectorStats()) {
            f << plan_name << ',' << v.stage_id << ',' << v.column << ',' << VectorTypeName(v.vector_type) << ','
              << v.vectors << ',' << v.rows << ',' << v.dict_entries << '\n';
        }
    }
    if (quiet) {
        return Ok();
    }
    std::cerr << "block stats (MiB): stage parts blocks | block_bytes flat [varchar heap] | dict4 adaptive4 "
                 "adaptive_min\n";
    uint64_t t_total = 0, t_flat = 0, t_heap = 0, t_a4 = 0, t_amin = 0;
    for (const auto &[stage, st] : stats) {
        uint64_t flat = 0, heap = 0, d4 = 0, a4 = 0, amin = 0;
        for (const auto &[c, s] : st.columns) {
            flat += s.FlatBytes();
            heap += s.heap_bytes;
            d4 += s.dict4_bytes;
            a4 += s.adaptive4_bytes;
            amin += s.adaptivemin_bytes;
        }
        t_total += st.total_bytes;
        t_flat += flat;
        t_heap += heap;
        t_a4 += a4;
        t_amin += amin;
        std::cerr << "  stage " << stage << " " << st.partitions << " " << st.blocks << " | " << MiB(st.total_bytes)
                  << " " << MiB(flat) << " [" << MiB(heap) << "] | " << MiB(d4) << " " << MiB(a4) << " ("
                  << Pct(a4, flat) << ") " << MiB(amin) << " (" << Pct(amin, flat) << ")\n";
    }
    std::cerr << "  total | " << MiB(t_total) << " " << MiB(t_flat) << " [" << MiB(t_heap) << "] | adaptive4 "
              << MiB(t_a4) << " (" << Pct(t_a4, t_flat) << ") adaptive_min " << MiB(t_amin) << " ("
              << Pct(t_amin, t_flat) << ")\n";
    return Ok();
}

} // namespace plume::ubench
