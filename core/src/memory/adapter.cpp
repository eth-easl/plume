#include "plume/memory/adapter.hpp"

#include "duckdb/common/exception.hpp"
#include "duckdb/common/types/hash.hpp"
#include "duckdb/common/types/string_type.hpp"
#include "duckdb/common/types/validity_mask.hpp"
#include "duckdb/common/types/vector.hpp"
#include "duckdb/common/vector/dictionary_vector.hpp"
#include "duckdb/common/vector/flat_vector.hpp"

#include <algorithm>
#include <atomic>
#include <cmath>
#include <cstdlib>
#include <cstring>
#include <new>
#include <utility>
#include <type_traits>

namespace plume::memory {

using duckdb::data_ptr_t;
using duckdb::const_data_ptr_t;
using duckdb::DataChunk;
using duckdb::FlatVector;
using duckdb::idx_t;
using duckdb::LogicalType;
using duckdb::string_t;
using duckdb::ValidityMask;
using duckdb::validity_t;
using duckdb::sel_t;
using duckdb::Vector;

namespace {

inline uint64_t ValidityWords(uint64_t rows) { return (rows + 63) / 64; }
inline uint64_t ValidityBytes(uint64_t rows) { return ValidityWords(rows) * sizeof(validity_t); }
inline bool IsDictionary(const ColumnDescriptor &d) { return (d.flags & kColDictionary) != 0; }

void SwizzleStrings(data_ptr_t base, uint64_t offset, idx_t rows) {
    auto *strs = reinterpret_cast<string_t *>(base + offset);
    for (idx_t r = 0; r < rows; r++) {
        if (!strs[r].IsInlined()) {
            auto off = reinterpret_cast<uint64_t>(strs[r].GetPointer());
            strs[r].SetPointer(reinterpret_cast<char *>(base + off));
        }
    }
}

void SwizzleVarchar(data_ptr_t base, const ColumnDescriptor &desc, idx_t rows) {
    if (IsDictionary(desc)) {
        SwizzleStrings(base, desc.validity_offset, desc.dict_size);
    } else {
        SwizzleStrings(base, desc.data_offset, rows);
    }
}

duckdb::buffer_ptr<duckdb::DictionaryEntry> DictionaryOf(data_ptr_t base, const ColumnDescriptor &d,
                                                         const LogicalType &type) {
    static std::atomic<uint64_t> next_id {0};
    const idx_t entries = idx_t(d.dict_size) + 1;
    auto entry = duckdb::make_buffer<duckdb::DictionaryEntry>(Vector(type, base + d.validity_offset, entries));
    ValidityMask validity(entries);
    validity.SetInvalid(d.dict_size);
    FlatVector::SetValidity(entry->data, validity);
    entry->id = "plume-block-dict-" + std::to_string(next_id.fetch_add(1, std::memory_order_relaxed));
    return entry;
}

duckdb::SelectionVector DictionaryIndices(const_data_ptr_t base, const ColumnDescriptor &d, idx_t start,
                                          idx_t count) {
    duckdb::SelectionVector sel(count);
    sel_t *out = sel.data();
    if (d.flags & kColIndex8) {
        const uint8_t *in = base + d.data_offset + start;
        for (idx_t i = 0; i < count; i++) {
            out[i] = in[i];
        }
    } else {
        const auto *in = reinterpret_cast<const uint16_t *>(base + d.data_offset) + start;
        for (idx_t i = 0; i < count; i++) {
            out[i] = in[i];
        }
    }
    return sel;
}

Result<const BlockHeader &> Header(const_data_ptr_t base, size_t size) {
    if (size < sizeof(BlockHeader)) {
        return Error("Block smaller than header", ErrorKind::InvalidInput);
    }
    auto &h = *reinterpret_cast<const BlockHeader *>(base);
    if (h.magic != kBlockMagic) {
        return Error("Bad block magic", ErrorKind::InvalidInput);
    }
    if (h.format_version != kFormatVersion) {
        return Error("Unsupported block format version " + std::to_string(h.format_version),
                     ErrorKind::InvalidInput);
    }
    if (h.total_size > size) {
        return Error("Block total_size exceeds buffer", ErrorKind::InvalidInput);
    }
    return h;
}

} // namespace

//===----------------------------------------------------------------------===//
// Import
//===----------------------------------------------------------------------===//

Result<Schema> ParseSchema(const_data_ptr_t base, size_t size) {
    TRY(const BlockHeader &h, Header(base, size));
    auto *descs = reinterpret_cast<const ColumnDescriptor *>(base + h.schema_offset);
    const char *names = reinterpret_cast<const char *>(base + h.names_offset);
    Schema schema;
    schema.columns.reserve(h.column_count);
    for (uint32_t c = 0; c < h.column_count; c++) {
        const auto &d = descs[c];
        Column col;
        col.name.assign(names + d.name_offset, d.name_length);
        col.type = {static_cast<TypeId>(d.type_id), d.decimal_width, d.decimal_scale};
        col.nullable = (d.flags & kColNullable) != 0;
        schema.columns.push_back(std::move(col));
    }
    return schema;
}

static void ReferenceBlockData(Vector &vec, data_ptr_t data, idx_t count) {
    vec.Reference(Vector(vec.GetType(), data, count));
}

Result<void> ImportBlock(data_ptr_t base, size_t size, DataChunk &out_chunk, Schema &out_schema) {
    TRY(const BlockHeader &h, Header(base, size));
    TRY(out_schema, ParseSchema(base, size));
    auto *descs = reinterpret_cast<const ColumnDescriptor *>(base + h.schema_offset);
    const idx_t rows = h.row_count;

    duckdb::vector<LogicalType> types;
    types.reserve(out_schema.size());
    for (auto &col : out_schema.columns) {
        types.push_back(ToLogicalType(col.type));
    }

    out_chunk.Destroy();
    out_chunk.InitializeEmpty(types);
    for (uint32_t c = 0; c < h.column_count; c++) {
        const auto &d = descs[c];
        Vector &vec = out_chunk.data[c];
        
        // swizzle non-inlined string_t offsets to absolute pointers.
        if (out_schema.columns[c].type.id == TypeId::VARCHAR) {
            SwizzleVarchar(base, d, rows);
        }
        if (IsDictionary(d)) {
            // Dictionary values referenced in the block, indices widened.
            vec.Dictionary(DictionaryOf(base, d, types[c]), DictionaryIndices(base, d, 0, rows), rows);
            continue;
        }

        // Fixed-width / string_t array: reference the in-block region (zero-copy).
        ReferenceBlockData(vec, base + d.data_offset, rows);

        if (d.validity_offset != 0) {
            ValidityMask mask(reinterpret_cast<validity_t *>(base + d.validity_offset), rows);
            FlatVector::SetValidity(vec, mask);
        }
    }
    out_chunk.SetChildCardinality(rows);
    return Ok();
}

Result<std::vector<std::unique_ptr<DataChunk>>> ImportBlockChunks(data_ptr_t base, size_t size, Schema &out_schema) {
    TRY(const BlockHeader &h, Header(base, size));
    TRY(out_schema, ParseSchema(base, size));
    auto *descs = reinterpret_cast<const ColumnDescriptor *>(base + h.schema_offset);
    const idx_t rows = h.row_count;

    duckdb::vector<LogicalType> types;
    std::vector<uint32_t> width(h.column_count);
    std::vector<duckdb::buffer_ptr<duckdb::DictionaryEntry>> dicts(h.column_count);
    types.reserve(out_schema.size());
    for (uint32_t c = 0; c < h.column_count; c++) {
        types.push_back(ToLogicalType(out_schema.columns[c].type));
        width[c] = PhysicalWidth(out_schema.columns[c].type);
        // Swizzle each VARCHAR column once over the whole block. Slices then reference the 
        // already-swizzled sub-arrays.
        if (out_schema.columns[c].type.id == TypeId::VARCHAR) {
            SwizzleVarchar(base, descs[c], rows);
        }
        if (IsDictionary(descs[c])) {
            dicts[c] = DictionaryOf(base, descs[c], types[c]);
        }
    }

    std::vector<std::unique_ptr<DataChunk>> chunks;
    for (idx_t start = 0; start < rows; start += STANDARD_VECTOR_SIZE) {
        const idx_t n = std::min<idx_t>(STANDARD_VECTOR_SIZE, rows - start);
        auto chunk = std::make_unique<DataChunk>();
        chunk->InitializeEmpty(types);
        for (uint32_t c = 0; c < h.column_count; c++) {
            const auto &d = descs[c];
            Vector &vec = chunk->data[c];
            if (dicts[c]) {
                vec.Dictionary(dicts[c], DictionaryIndices(base, d, start, n), n);
                continue;
            }
            // Fixed-width / string_t slice: reference the in-block sub-array.
            ReferenceBlockData(vec, base + d.data_offset + uint64_t(start) * width[c], n);
            if (d.validity_offset != 0) {
                // NOTE: `start` is a multiple of STANDARD_VECTOR_SIZE (a multiple of 64), so the 
                //       slice begins on a validity-word boundary.
                auto *mask_words = reinterpret_cast<validity_t *>(
                    base + d.validity_offset + (uint64_t(start) / 64) * sizeof(validity_t));
                ValidityMask mask(mask_words, n);
                FlatVector::SetValidity(vec, mask);
            }
        }
        chunk->SetChildCardinality(n);
        chunks.push_back(std::move(chunk));
    }
    return chunks;
}

//===----------------------------------------------------------------------===//
// Export
//===----------------------------------------------------------------------===//

namespace {

using duckdb::UnifiedVectorFormat;

struct ColumnEncoding {
    bool dict = false;
    uint32_t index_width = 0;
    uint32_t entries = 0;
};

// Block layout: absolute offsets of every region, computed from the row/heap counts. 
struct BlockLayout {
    std::vector<uint32_t> width;        // bytes per row per column (dictionary: index width)
    std::vector<uint32_t> value_width;  // physical width of the column's values
    std::vector<uint64_t> data_off;     // absolute data-region offset per column
    std::vector<uint64_t> valid_off;    // absolute validity offset (0 == not nullable / dictionary)
    std::vector<uint64_t> dict_off;     // absolute dictionary offset (0 == none)
    std::vector<uint32_t> dict_entries; // dictionary values, the NULL entry included
    std::vector<uint32_t> name_rel;     // name offset relative to names_off
    uint64_t schema_off = 0, names_off = 0, heap_off = 0, total = 0;
};

BlockLayout ComputeLayout(const Schema &schema, uint64_t rows, uint64_t heap_size,
                          const std::vector<ColumnEncoding> *enc = nullptr) {
    const uint32_t ncol = static_cast<uint32_t>(schema.size());
    BlockLayout L;
    L.width.resize(ncol);
    L.value_width.resize(ncol);
    L.data_off.resize(ncol);
    L.valid_off.assign(ncol, 0);
    L.dict_off.assign(ncol, 0);
    L.dict_entries.assign(ncol, 0);
    L.name_rel.resize(ncol);

    uint64_t cur = sizeof(BlockHeader);
    L.schema_off = cur;
    cur += uint64_t(ncol) * sizeof(ColumnDescriptor);
    L.names_off = cur;
    uint32_t names_cur = 0;
    for (uint32_t c = 0; c < ncol; c++) {
        L.value_width[c] = PhysicalWidth(schema.columns[c].type);
        const bool dict = enc && (*enc)[c].dict;
        L.width[c] = dict ? (*enc)[c].index_width : L.value_width[c];
        L.name_rel[c] = names_cur;
        names_cur += static_cast<uint32_t>(schema.columns[c].name.size());
    }
    cur += names_cur;
    for (uint32_t c = 0; c < ncol; c++) {
        cur = AlignUp(cur, kDataAlign);
        L.data_off[c] = cur;
        cur += rows * L.width[c];
        if (enc && (*enc)[c].dict) {
            if ((*enc)[c].entries > 0) {
                cur = AlignUp(cur, kDataAlign);
                L.dict_off[c] = cur;
                L.dict_entries[c] = (*enc)[c].entries;
                cur += uint64_t((*enc)[c].entries) * L.value_width[c];
            }
        } else if (schema.columns[c].nullable) {
            cur = AlignUp(cur, kValidityAlign);
            L.valid_off[c] = cur;
            cur += ValidityBytes(rows);
        }
    }
    L.heap_off = AlignUp(cur, kDataAlign);
    L.total = L.heap_off + heap_size;
    return L;
}

void WriteBlockHeader(data_ptr_t base, const Schema &schema, const BlockLayout &L, uint64_t rows, uint64_t heap_size) {
    const uint32_t ncol = static_cast<uint32_t>(schema.size());
    auto &h = *reinterpret_cast<BlockHeader *>(base);
    h = {};
    h.magic = kBlockMagic;
    h.format_version = kFormatVersion;
    h.column_count = ncol;
    h.row_count = rows;
    h.total_size = L.total;
    h.schema_offset = L.schema_off;
    h.names_offset = L.names_off;
    h.heap_offset = L.heap_off;
    h.heap_size = heap_size;

    auto *descs = reinterpret_cast<ColumnDescriptor *>(base + L.schema_off);
    char *names = reinterpret_cast<char *>(base + L.names_off);
    for (uint32_t c = 0; c < ncol; c++) {
        const auto &col = schema.columns[c];
        auto &d = descs[c];
        d = {};
        d.type_id = static_cast<uint8_t>(col.type.id);
        d.decimal_width = col.type.decimal_width;
        d.decimal_scale = col.type.decimal_scale;
        d.flags = col.nullable ? kColNullable : 0;
        d.name_offset = L.name_rel[c];
        d.name_length = static_cast<uint32_t>(col.name.size());
        d.data_offset = L.data_off[c];
        d.validity_offset = L.valid_off[c];
        if (L.dict_off[c] != 0) {
            d.flags |= kColDictionary | (L.width[c] == 1 ? kColIndex8 : 0);
            d.dict_size = L.dict_entries[c] - 1;
            d.validity_offset = L.dict_off[c];
        }
        std::memcpy(names + L.name_rel[c], col.name.data(), col.name.size());
    }
}

// Calls f(PSEL, USEL) with std::true_type/std::false_type for whether a part selection and a
// vector selection are present, so the row loops are instantiated without per-row branches.
template <class F>
inline void DispatchSel(const sel_t *psel, const sel_t *usel, F &&f) {
    using Y = std::true_type;
    using N = std::false_type;
    if (psel) {
        usel ? f(Y {}, Y {}) : f(Y {}, N {});
    } else {
        usel ? f(N {}, Y {}) : f(N {}, N {});
    }
}

// Source row of the part's i-th row: the part selection (else row start + i), then the vector's
// own selection.
template <bool PSEL, bool USEL>
inline idx_t SourceRow(const sel_t *psel, const sel_t *usel, idx_t start, idx_t i) {
    const idx_t r = PSEL ? psel[i] : start + i;
    return USEL ? usel[r] : r;
}

inline const sel_t *VectorSel(const UnifiedVectorFormat &u) { return u.sel->IsSet() ? u.sel->data() : nullptr; }

struct Fixed16 {
    uint64_t lo, hi;
};

template <class T>
void CopyFixed(data_ptr_t dst, const_data_ptr_t src, const sel_t *psel, const sel_t *usel, idx_t start,
               idx_t count) {
    auto *d = reinterpret_cast<T *>(dst);
    auto *s = reinterpret_cast<const T *>(src);
    DispatchSel(psel, usel, [&](auto p, auto u) {
        constexpr bool P = decltype(p)::value, U = decltype(u)::value;
        if constexpr (!P && !U) {
            std::memcpy(d, s + start, count * sizeof(T));
        } else {
            for (idx_t i = 0; i < count; i++) {
                d[i] = s[SourceRow<P, U>(psel, usel, start, i)];
            }
        }
    });
}

using CopyFn = void (*)(data_ptr_t, const_data_ptr_t, const sel_t *, const sel_t *, idx_t, idx_t);

CopyFn GetCopyFunction(uint32_t width) {
    switch (width) {
    case 1: return CopyFixed<uint8_t>;
    case 2: return CopyFixed<uint16_t>;
    case 4: return CopyFixed<uint32_t>;
    case 8: return CopyFixed<uint64_t>;
    case 16: return CopyFixed<Fixed16>;
    default: return nullptr;
    }
}

// Clears the validity bits of the part's NULL rows, which land at output rows [out, out + count).
void CopyNulls(validity_t *dst, const UnifiedVectorFormat &u, const sel_t *psel, idx_t start, idx_t out,
               idx_t count) {
    if (u.validity.CannotHaveNull()) {
        return;
    }
    DispatchSel(psel, VectorSel(u), [&](auto p, auto v) {
        constexpr bool P = decltype(p)::value, U = decltype(v)::value;
        const sel_t *usel = VectorSel(u);
        for (idx_t i = 0; i < count; i++) {
            if (!u.validity.RowIsValidUnsafe(SourceRow<P, U>(psel, usel, start, i))) {
                const idx_t o = out + i;
                dst[o / 64] &= ~(validity_t(1) << (o % 64));
            }
        }
    });
}

// Copies the part's strings to `dst`, long ones into the heap at `heap_cur` (stored as offsets).
// Two passes: the string_t gather issues independent loads (the source rows of a split part are
// scattered over a chunk that is usually no longer cached), and only then are the bodies copied.
void CopyStrings(data_ptr_t base, string_t *dst, const UnifiedVectorFormat &u, const sel_t *psel, idx_t start,
                 idx_t count, uint64_t &heap_cur) {
    auto *src = UnifiedVectorFormat::GetData<string_t>(u);
    const bool has_null = !u.validity.CannotHaveNull();
    DispatchSel(psel, VectorSel(u), [&](auto p, auto v) {
        constexpr bool P = decltype(p)::value, U = decltype(v)::value;
        const sel_t *usel = VectorSel(u);
        for (idx_t i = 0; i < count; i++) {
            const idx_t r = SourceRow<P, U>(psel, usel, start, i);
            dst[i] = has_null && !u.validity.RowIsValidUnsafe(r) ? string_t() : src[r]; // NULL -> inlined empty
        }
    });
    for (idx_t i = 0; i < count; i++) {
        string_t &s = dst[i];
        if (!s.IsInlined()) {
            std::memcpy(base + heap_cur, s.GetData(), s.GetSize());
            s.SetPointer(reinterpret_cast<char *>(static_cast<uintptr_t>(heap_cur)));
            heap_cur += s.GetSize();
        }
    }
}

uint64_t HeapBytes(const UnifiedVectorFormat &u, const sel_t *psel, idx_t start, idx_t count) {
    auto *strs = UnifiedVectorFormat::GetData<string_t>(u);
    const bool has_null = !u.validity.CannotHaveNull();
    uint64_t heap = 0;
    DispatchSel(psel, VectorSel(u), [&](auto p, auto v) {
        constexpr bool P = decltype(p)::value, U = decltype(v)::value;
        const sel_t *usel = VectorSel(u);
        for (idx_t i = 0; i < count; i++) {
            const idx_t r = SourceRow<P, U>(psel, usel, start, i);
            const string_t &s = strs[r];
            const bool counted = !s.IsInlined() && (!has_null || u.validity.RowIsValidUnsafe(r));
            heap += counted ? s.GetSize() : 0;
        }
    });
    return heap;
}

// Adds each row's heap bytes (see HeapBytes) to row_heap[i].
void AddRowHeapBytes(const UnifiedVectorFormat &u, const sel_t *psel, idx_t start, idx_t count, uint64_t *row_heap) {
    auto *strs = UnifiedVectorFormat::GetData<string_t>(u);
    const bool has_null = !u.validity.CannotHaveNull();
    DispatchSel(psel, VectorSel(u), [&](auto p, auto v) {
        constexpr bool P = decltype(p)::value, U = decltype(v)::value;
        const sel_t *usel = VectorSel(u);
        for (idx_t i = 0; i < count; i++) {
            const idx_t r = SourceRow<P, U>(psel, usel, start, i);
            const string_t &s = strs[r];
            const bool counted = !s.IsInlined() && (!has_null || u.validity.RowIsValidUnsafe(r));
            row_heap[i] += counted ? s.GetSize() : 0;
        }
    });
}

// Clears the validity bits past `rows` in the mask's last word.
inline void TrimValidity(validity_t *mask, uint64_t rows) {
    if (rows % 64 != 0) {
        mask[ValidityWords(rows) - 1] &= (validity_t(1) << (rows % 64)) - 1;
    }
}

// Zeroes every byte of the block outside the column regions and the heap (header, alignment gaps).
void ZeroGaps(data_ptr_t base, const BlockLayout &L, uint64_t rows) {
    uint64_t cur = 0;
    auto zero_to = [&](uint64_t off) {
        if (off > cur) {
            std::memset(base + cur, 0, off - cur);
        }
    };
    for (size_t c = 0; c < L.width.size(); c++) {
        zero_to(L.data_off[c]);
        cur = L.data_off[c] + rows * L.width[c];
        if (L.dict_off[c] != 0) {
            zero_to(L.dict_off[c]);
            cur = L.dict_off[c] + uint64_t(L.dict_entries[c]) * L.value_width[c];
        }
        if (L.valid_off[c] != 0) {
            zero_to(L.valid_off[c]);
            cur = L.valid_off[c] + ValidityBytes(rows);
        }
    }
    zero_to(L.heap_off);
}

void WriteBlockData(data_ptr_t base, const Schema &schema, const std::vector<ChunkSelection> &parts,
                    const std::vector<const UnifiedVectorFormat *> &uf, const BlockLayout &L, uint64_t rows) {
    const uint32_t ncol = static_cast<uint32_t>(schema.size());
    uint64_t heap_cur = L.heap_off;
    for (uint32_t c = 0; c < ncol; c++) {
        const bool is_varchar = schema.columns[c].type.id == TypeId::VARCHAR;
        const uint32_t w = L.width[c];
        const CopyFn copy = is_varchar ? nullptr : GetCopyFunction(w);
        validity_t *mask = nullptr;
        if (L.valid_off[c] != 0) {
            mask = reinterpret_cast<validity_t *>(base + L.valid_off[c]);
            const uint64_t words = ValidityWords(rows);
            std::fill(mask, mask + words, ~validity_t(0));
            if (rows % 64 != 0) {
                mask[words - 1] = (validity_t(1) << (rows % 64)) - 1;
            }
        }
        data_ptr_t dst = base + L.data_off[c];
        idx_t out_row = 0;
        for (size_t p = 0; p < parts.size(); p++) {
            const auto &u = uf[p][c];
            const sel_t *psel = parts[p].sel;
            const idx_t count = parts[p].count;
            if (is_varchar) {
                CopyStrings(base, reinterpret_cast<string_t *>(dst) + out_row, u, psel, 0, count, heap_cur);
            } else if (copy) {
                copy(dst + size_t(out_row) * w, u.data, psel, VectorSel(u), 0, count);
            } else {
                const sel_t *usel = VectorSel(u);
                for (idx_t i = 0; i < count; i++) {
                    const idx_t r = psel ? psel[i] : i;
                    std::memcpy(dst + size_t(out_row + i) * w, u.data + size_t(usel ? usel[r] : r) * w, w);
                }
            }
            if (mask) {
                CopyNulls(mask, u, psel, 0, out_row, count);
            }
            out_row += count;
        }
    }
}

template <typename Alloc>
auto BuildBlock(const Schema &schema, const std::vector<ChunkSelection> &parts, Alloc allocate) {
    const uint32_t ncol = static_cast<uint32_t>(schema.size());
    std::vector<const UnifiedVectorFormat *> uf(parts.size());
    std::vector<std::unique_ptr<UnifiedVectorFormat[]>> formats(parts.size());
    uint64_t rows = 0;
    uint64_t heap_size = 0;
    for (size_t p = 0; p < parts.size(); p++) {
        rows += parts[p].count;
        formats[p].reset(new UnifiedVectorFormat[ncol]);
        for (uint32_t c = 0; c < ncol; c++) {
            parts[p].chunk->data[c].ToUnifiedFormat(formats[p][c]);
            if (schema.columns[c].type.id == TypeId::VARCHAR) {
                heap_size += HeapBytes(formats[p][c], parts[p].sel, 0, parts[p].count);
            }
        }
        uf[p] = formats[p].get();
    }

    const BlockLayout L = ComputeLayout(schema, rows, heap_size);
    data_ptr_t base = allocate(L.total);
    ZeroGaps(base, L, rows);
    WriteBlockHeader(base, schema, L, rows, heap_size);
    WriteBlockData(base, schema, parts, uf, L, rows);
    return base;
}

Result<void> ValidateParts(const Schema &schema, const std::vector<ChunkSelection> &parts) {
    const uint32_t ncol = static_cast<uint32_t>(schema.size());
    for (const auto &part : parts) {
        if (part.chunk == nullptr) {
            return Error("Plume: export got a null chunk", ErrorKind::InvalidInput);
        }
        if (part.chunk->ColumnCount() != ncol) {
            return Error("Plume: schema/chunk column count mismatch", ErrorKind::InvalidInput);
        }
        if (part.count > part.chunk->size()) {
            return Error("Plume: selection count exceeds chunk size", ErrorKind::InvalidInput);
        }
    }
    return Ok();
}

} // namespace

Result<OwnedBlock> ExportChunks(const Schema &schema, const std::vector<DataChunk *> &chunks, Allocator &alloc) {
    if (chunks.empty()) {
        return Error("Plume: ExportChunks requires at least one chunk", ErrorKind::InvalidInput);
    }
    std::vector<ChunkSelection> parts;
    parts.reserve(chunks.size());
    for (auto *chunk : chunks) {
        parts.push_back({chunk, nullptr, chunk ? chunk->size() : 0});
    }
    TRYV(ValidateParts(schema, parts));

    OwnedBlock block;
    block.data = BuildBlock(schema, parts, [&](uint64_t total) {
        block.size = total;
        return alloc.Allocate(total);
    });
    return block;
}

Result<OwnedBlock> ExportChunk(const Schema &schema, DataChunk &chunk, Allocator &alloc) {
    return ExportChunks(schema, {&chunk}, alloc);
}

Result<DataBuffer> ExportSelection(const Schema &schema, const std::vector<ChunkSelection> &parts) {
    TRYV(ValidateParts(schema, parts));
    DataBuffer buf;
    BuildBlock(schema, parts, [&](uint64_t total) {
        buf = DataBuffer(total); // malloc-backed; owned by the caller / AddOutput
        return reinterpret_cast<data_ptr_t>(buf.mutable_data());
    });
    return buf;
}

//===----------------------------------------------------------------------===//
// BlockWriter
//===----------------------------------------------------------------------===//

namespace {

// A writer's first block starts with this byte budget and grows by kGrowth up to max_bytes, so a
// partition that receives little data only takes memory in proportion to it.
constexpr uint64_t kInitialBlockBytes = 64u << 10;
constexpr uint64_t kGrowth = 4;

// Copies `rows` rows and `heap_size` heap bytes of a block from layout Ls (in src) to layout Ld (in
// dst), rebasing the long strings' heap offsets of `varchar_cols` (flat VARCHAR columns). Validity
// is copied in whole words. Dictionary columns' indices are copied when both layouts have the same
// index width (else the caller writes them).
void MoveRows(data_ptr_t dst, const BlockLayout &Ld, const_data_ptr_t src, const BlockLayout &Ls, idx_t rows,
              uint64_t heap_size, const std::vector<uint32_t> &varchar_cols) {
    for (size_t c = 0; c < Ld.width.size(); c++) {
        if (Ld.width[c] == Ls.width[c]) {
            std::memcpy(dst + Ld.data_off[c], src + Ls.data_off[c], size_t(rows) * Ld.width[c]);
        }
        if (Ld.valid_off[c] != 0) {
            std::memcpy(dst + Ld.valid_off[c], src + Ls.valid_off[c], ValidityBytes(rows));
        }
    }
    std::memcpy(dst + Ld.heap_off, src + Ls.heap_off, heap_size);
    if (Ld.heap_off == Ls.heap_off) {
        return;
    }
    for (uint32_t c : varchar_cols) {
        auto *strs = reinterpret_cast<string_t *>(dst + Ld.data_off[c]);
        for (idx_t r = 0; r < rows; r++) {
            if (!strs[r].IsInlined()) {
                const auto off = reinterpret_cast<uintptr_t>(strs[r].GetPointer()) - Ls.heap_off + Ld.heap_off;
                strs[r].SetPointer(reinterpret_cast<char *>(off));
            }
        }
    }
}

// Rebases the heap offsets of long strings by `delta`.
void RebaseStrings(string_t *strs, idx_t count, int64_t delta) {
    for (idx_t i = 0; i < count; i++) {
        if (!strs[i].IsInlined()) {
            const auto off = static_cast<uintptr_t>(int64_t(reinterpret_cast<uintptr_t>(strs[i].GetPointer())) + delta);
            strs[i].SetPointer(reinterpret_cast<char *>(off));
        }
    }
}

data_ptr_t AllocateBlock(uint64_t size) {
    auto *p = static_cast<data_ptr_t>(std::malloc(size));
    if (!p) {
        throw std::bad_alloc();
    }
    return p;
}

// While a block is built, dictionary indices are stored as uint16 and NULL as this placeholder.
constexpr uint16_t kNullIndex = 0xFFFF;
constexpr uint32_t kUnmapped = 0xFFFFFFFF;
// The index width the writer's buffer gives a dictionary column.
constexpr uint32_t kBuildIndexWidth = 2;

template <uint32_t W>
inline uint64_t HashFixed(const_data_ptr_t p) {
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

uint64_t HashValue(const_data_ptr_t p, uint32_t width) {
    switch (width) {
    case 1: return HashFixed<1>(p);
    case 2: return HashFixed<2>(p);
    case 4: return HashFixed<4>(p);
    case 8: return HashFixed<8>(p);
    default: return HashFixed<16>(p);
    }
}

} // namespace

// A dictionary-encoded column of the block being built: the merged dictionary (values deduplicated
// by hashing each source dictionary entry once) and, per input dictionary seen in the block, the
// map from its entries to the merged ones.
struct DictColumn {
    struct Source {
        const_data_ptr_t data; // the input dictionary's values (its identity)
        Vector keep;           // keeps them alive, so `data` can't be reused by another dictionary
        std::vector<uint32_t> remap;
    };
    std::vector<uint8_t> values; // entries * value width (VARCHAR: string_t, long ones in the heap)
    std::vector<uint64_t> hashes;
    std::vector<uint64_t> slots; // open addressing: (hash high half) | (entry + 1), 0 = empty
    uint32_t entries = 0;
    std::vector<Source> sources;
    size_t last_source = 0;

    void Reset() {
        values.clear();
        hashes.clear();
        slots.assign(64, 0);
        entries = 0;
        sources.clear();
        last_source = 0;
    }
};

struct BlockWriter::Impl {
    Schema schema;
    size_t max_bytes;
    bool allow_dictionary = false;
    std::vector<uint32_t> varchar_cols; // all VARCHAR columns
    std::vector<CopyFn> copy;           // per fixed-width column (nullptr: generic per-row copy)
    uint64_t overhead = 0;              // header, descriptors, names and worst-case alignment padding
    double heap_per_row = -1;           // flat VARCHAR heap bytes per row seen last (< 0: none yet)
    double dict_per_row = -1;           // dictionary bytes (values + long strings) per row seen last
    uint64_t budget = 0;                // byte budget of the current block (grows up to max_bytes)
    std::vector<bool> flat_only;        // columns this writer no longer dictionary-encodes

    // The block being built.
    std::vector<ColumnEncoding> enc;    // per column: dictionary-encoded in this block?
    std::vector<uint32_t> flat_varchar; // VARCHAR columns stored flat in this block
    std::vector<uint32_t> dict_cols;
    std::vector<DictColumn> dicts;      // per column (used by dictionary columns)
    uint64_t dict_bytes = 0;            // dictionary values kept aside (VARCHAR bodies are in the heap)
    uint64_t dict_heap = 0;             // heap bytes of the dictionaries' long strings
    double fixed_per_row = 0;           // column bytes + validity bits per row

    data_ptr_t buf = nullptr; // the block being built, laid out for `capacity` rows
    uint64_t buf_size = 0;
    BlockLayout L;
    idx_t capacity = 0;
    idx_t rows = 0;
    uint64_t heap_end = 0; // absolute offset of the next heap byte
    std::vector<uint64_t> row_heap;

    idx_t CapacityFor(uint64_t bytes) const;
    void InitLayout(data_ptr_t block) const;
    void Start(const UnifiedVectorFormat *formats, const Vector *vectors, const sel_t *psel, idx_t start, idx_t count);
    void Grow();
    idx_t FitRows(const UnifiedVectorFormat *formats, const sel_t *psel, idx_t start, idx_t count, uint64_t space);
    uint64_t FlatHeapBytes(const UnifiedVectorFormat *formats, const sel_t *psel, idx_t start, idx_t count) const;

    enum class MapStatus { OK, INCOMPATIBLE, ENTRIES, SPACE };
    // Maps rows [0, n) (as in Append) of dictionary column c into its indices; returns how many
    // were mapped and why it stopped short.
    std::pair<idx_t, MapStatus> MapDictionary(uint32_t c, const UnifiedVectorFormat &u, const Vector &v,
                                              const sel_t *psel, idx_t base, idx_t n, uint64_t heap_reserve);
    // The merged entry of input dictionary value `src`, added if new; kUnmapped if it can't be added.
    uint32_t AddEntry(uint32_t c, const UnifiedVectorFormat &u, idx_t src, uint64_t heap_reserve, MapStatus &status);
    uint32_t MaxEntries() const {
        return static_cast<uint32_t>(std::min<idx_t>(kMaxDictEntries, std::max<idx_t>(255, capacity / 2)));
    }
    DataBuffer FinishDictionaryBlock(uint64_t heap_size);
};

BlockWriter::BlockWriter(Schema schema, size_t max_bytes, bool allow_dictionary)
    : impl_(std::make_unique<Impl>()) {
    auto &w = *impl_;
    w.max_bytes = max_bytes;
    w.allow_dictionary = allow_dictionary;
    w.budget = std::min<uint64_t>(max_bytes, kInitialBlockBytes);
    const uint32_t ncol = static_cast<uint32_t>(schema.size());
    w.copy.resize(ncol, nullptr);
    w.flat_only.assign(ncol, false);
    w.enc.assign(ncol, ColumnEncoding {});
    w.dicts.resize(ncol);
    uint64_t names = 0;
    for (uint32_t c = 0; c < ncol; c++) {
        const auto &col = schema.columns[c];
        names += col.name.size();
        if (col.type.id == TypeId::VARCHAR) {
            w.varchar_cols.push_back(c);
        } else {
            w.copy[c] = GetCopyFunction(PhysicalWidth(col.type));
        }
    }
    w.overhead = sizeof(BlockHeader) + uint64_t(ncol) * (sizeof(ColumnDescriptor) + 2 * kDataAlign + kValidityAlign + 8) +
                 names + kDataAlign;
    w.schema = std::move(schema);
}

BlockWriter::~BlockWriter() { std::free(impl_->buf); }

// Rows that fit `bytes`, given the heap bytes per row seen so far plus a margin, so a block
// normally fills up on rows rather than heap.
idx_t BlockWriter::Impl::CapacityFor(uint64_t bytes) const {
    const double per_row = fixed_per_row + (flat_varchar.empty() ? 0.0 : std::max(heap_per_row, 0.0) * 1.05) +
                           (dict_cols.empty() ? 0.0 : std::max(dict_per_row, 0.0) * 1.05);
    double avail = bytes > overhead ? double(bytes - overhead) : 0.0;
    if (!dict_cols.empty() && dict_per_row < 0) {
        avail *= 7.0 / 8.0; // no dictionary seen yet: keep an eighth for the dictionaries
    }
    return static_cast<idx_t>(std::max(1.0, std::floor(avail / std::max(per_row, 1.0))));
}

// Zeroes the gaps of layout L in `block` and sets the validity of all `capacity` rows.
void BlockWriter::Impl::InitLayout(data_ptr_t block) const {
    ZeroGaps(block, L, capacity);
    for (size_t c = 0; c < L.width.size(); c++) {
        if (L.valid_off[c] != 0) {
            auto *mask = reinterpret_cast<validity_t *>(block + L.valid_off[c]);
            std::fill(mask, mask + ValidityWords(capacity), ~validity_t(0));
        }
    }
}

uint64_t BlockWriter::Impl::FlatHeapBytes(const UnifiedVectorFormat *formats, const sel_t *psel, idx_t start,
                                          idx_t count) const {
    uint64_t heap = 0;
    for (uint32_t c : flat_varchar) {
        heap += HeapBytes(formats[c], psel, start, count);
    }
    return heap;
}

// Decides per column whether this block stores it dictionary-encoded (the input carries a small
// dictionary) and lays the block out.
void BlockWriter::Impl::Start(const UnifiedVectorFormat *formats, const Vector *vectors, const sel_t *psel,
                              idx_t start, idx_t count) {
    const uint32_t ncol = static_cast<uint32_t>(schema.size());
    flat_varchar.clear();
    dict_cols.clear();
    fixed_per_row = 0;
    for (uint32_t c = 0; c < ncol; c++) {
        const auto &col = schema.columns[c];
        const bool dict = allow_dictionary && vectors && !flat_only[c] && CarriesDictionary(vectors[c]);
        enc[c] = dict ? ColumnEncoding {true, kBuildIndexWidth, 0} : ColumnEncoding {};
        if (dict) {
            dict_cols.push_back(c);
            dicts[c].Reset();
            fixed_per_row += kBuildIndexWidth;
        } else {
            fixed_per_row += PhysicalWidth(col.type) + (col.nullable ? 0.125 : 0);
            if (col.type.id == TypeId::VARCHAR) {
                flat_varchar.push_back(c);
            }
        }
    }
    dict_bytes = 0;
    dict_heap = 0;
    if (!flat_varchar.empty() && heap_per_row < 0) {
        heap_per_row = double(FlatHeapBytes(formats, psel, start, count)) / double(count);
    }
    capacity = CapacityFor(budget);
    L = ComputeLayout(schema, capacity, 0, &enc);
    const uint64_t need = std::max<uint64_t>(budget, L.heap_off);
    if (buf_size < need) {
        std::free(buf);
        buf = AllocateBlock(need);
        buf_size = need;
    }
    InitLayout(buf);
    rows = 0;
    heap_end = L.heap_off;
}

// Moves the block into a buffer with a kGrowth times larger budget.
void BlockWriter::Impl::Grow() {
    const uint64_t heap_size = heap_end - L.heap_off;
    if (rows > 0) {
        if (!flat_varchar.empty()) {
            heap_per_row = double(heap_size - dict_heap) / double(rows);
        }
        if (!dict_cols.empty()) {
            dict_per_row = double(dict_bytes + dict_heap) / double(rows);
        }
    }
    budget = std::min<uint64_t>(max_bytes, budget * kGrowth);
    const BlockLayout old = L;
    capacity = std::max(CapacityFor(budget), capacity);
    L = ComputeLayout(schema, capacity, 0, &enc);
    const uint64_t need = std::max<uint64_t>(budget, L.heap_off + heap_size + dict_bytes);
    data_ptr_t grown = AllocateBlock(need);
    InitLayout(grown);
    MoveRows(grown, L, buf, old, rows, heap_size, flat_varchar);
    for (uint32_t c : dict_cols) {
        if (schema.columns[c].type.id == TypeId::VARCHAR) {
            RebaseStrings(reinterpret_cast<string_t *>(dicts[c].values.data()), dicts[c].entries,
                          int64_t(L.heap_off) - int64_t(old.heap_off));
        }
    }
    std::free(buf);
    buf = grown;
    buf_size = need;
    heap_end = L.heap_off + heap_size;
}

// The longest prefix of the rows whose strings fit `space` heap bytes.
idx_t BlockWriter::Impl::FitRows(const UnifiedVectorFormat *formats, const sel_t *psel, idx_t start, idx_t count,
                                 uint64_t space) {
    row_heap.assign(count, 0);
    for (uint32_t c : flat_varchar) {
        AddRowHeapBytes(formats[c], psel, start, count, row_heap.data());
    }
    uint64_t used = 0;
    for (idx_t i = 0; i < count; i++) {
        used += row_heap[i];
        if (used > space) {
            return i;
        }
    }
    return count;
}

uint32_t BlockWriter::Impl::AddEntry(uint32_t c, const UnifiedVectorFormat &u, idx_t src, uint64_t heap_reserve,
                                     MapStatus &status) {
    DictColumn &d = dicts[c];
    const bool is_varchar = schema.columns[c].type.id == TypeId::VARCHAR;
    const uint32_t vw = L.value_width[c];
    const_data_ptr_t value;
    uint32_t len = 0;
    string_t str;
    if (is_varchar) {
        str = UnifiedVectorFormat::GetData<string_t>(u)[src];
        len = str.GetSize();
        value = reinterpret_cast<const_data_ptr_t>(str.GetData());
    } else {
        value = u.data + size_t(src) * vw;
    }
    const uint64_t h = is_varchar ? duckdb::Hash(reinterpret_cast<const char *>(value), len) : HashValue(value, vw);
    const uint64_t tag = h & 0xFFFFFFFF00000000ULL;
    const uint64_t mask = d.slots.size() - 1;
    uint64_t slot = h & mask;
    for (;; slot = (slot + 1) & mask) {
        const uint64_t e = d.slots[slot];
        if (e == 0) {
            break;
        }
        if ((e & 0xFFFFFFFF00000000ULL) != tag) {
            continue;
        }
        const uint32_t idx = uint32_t(e) - 1;
        if (is_varchar) {
            const auto &have = reinterpret_cast<const string_t *>(d.values.data())[idx];
            if (have.GetSize() != len) {
                continue;
            }
            const char *hp = have.IsInlined() ? have.GetPrefix()
                                              : reinterpret_cast<const char *>(buf) +
                                                    reinterpret_cast<uintptr_t>(have.GetPointer());
            if (std::memcmp(hp, value, len) == 0) {
                return idx;
            }
        } else if (std::memcmp(d.values.data() + size_t(idx) * vw, value, vw) == 0) {
            return idx;
        }
    }
    // A new entry.
    if (d.entries >= MaxEntries()) {
        status = MapStatus::ENTRIES;
        return kUnmapped;
    }
    const uint64_t body = is_varchar && !str.IsInlined() ? len : 0;
    if (heap_end + heap_reserve + dict_bytes + vw + body > buf_size) {
        if (rows > 0 || d.entries > 0 || budget < max_bytes) {
            status = MapStatus::SPACE;
            return kUnmapped;
        }
        // The first row of a block at its largest budget: make room.
        const uint64_t need = heap_end + heap_reserve + dict_bytes + vw + body;
        auto *grown = static_cast<data_ptr_t>(std::realloc(buf, need));
        if (!grown) {
            throw std::bad_alloc();
        }
        buf = grown;
        buf_size = need;
    }
    const uint32_t idx = d.entries++;
    d.values.resize(size_t(d.entries) * vw);
    if (is_varchar) {
        string_t stored = str;
        if (body) {
            std::memcpy(buf + heap_end, value, len);
            stored.SetPointer(reinterpret_cast<char *>(static_cast<uintptr_t>(heap_end)));
            heap_end += len;
            dict_heap += len;
        }
        reinterpret_cast<string_t *>(d.values.data())[idx] = stored;
    } else {
        std::memcpy(d.values.data() + size_t(idx) * vw, value, vw);
    }
    dict_bytes += vw;
    d.hashes.push_back(h);
    if (uint64_t(d.entries) * 2 > d.slots.size()) {
        d.slots.assign(d.slots.size() * 2, 0);
        const uint64_t m = d.slots.size() - 1;
        for (uint32_t i = 0; i < d.entries; i++) {
            uint64_t s = d.hashes[i] & m;
            while (d.slots[s] != 0) {
                s = (s + 1) & m;
            }
            d.slots[s] = (d.hashes[i] & 0xFFFFFFFF00000000ULL) | (i + 1);
        }
    } else {
        d.slots[slot] = tag | (idx + 1);
    }
    return idx;
}

std::pair<idx_t, BlockWriter::Impl::MapStatus>
BlockWriter::Impl::MapDictionary(uint32_t c, const UnifiedVectorFormat &u, const Vector &v, const sel_t *psel,
                                 idx_t base, idx_t n, uint64_t heap_reserve) {
    if (!CarriesDictionary(v)) {
        return {0, MapStatus::INCOMPATIBLE};
    }
    DictColumn &d = dicts[c];
    // The input dictionary's map, found by the address of its values.
    if (d.last_source >= d.sources.size() || d.sources[d.last_source].data != u.data) {
        auto it = std::find_if(d.sources.begin(), d.sources.end(),
                               [&](const DictColumn::Source &s) { return s.data == u.data; });
        if (it == d.sources.end()) {
            const idx_t size = duckdb::DictionaryVector::DictionarySize(v).GetIndex();
            d.sources.push_back({u.data, Vector::Ref(duckdb::DictionaryVector::Child(v)),
                                 std::vector<uint32_t>(size, kUnmapped)});
            it = d.sources.end() - 1;
        }
        d.last_source = static_cast<size_t>(it - d.sources.begin());
    }
    auto &remap = d.sources[d.last_source].remap;
    // (re-derived after adding an entry, which may reallocate the buffer)
    auto *out = reinterpret_cast<uint16_t *>(buf + L.data_off[c]) + rows;
    const sel_t *usel = VectorSel(u);
    for (idx_t i = 0; i < n; i++) {
        const idx_t r = psel ? psel[i] : base + i;
        const idx_t src = usel ? usel[r] : r;
        uint32_t m = remap[src];
        if (m == kUnmapped) {
            if (!u.validity.RowIsValid(src)) {
                m = kNullIndex;
            } else {
                MapStatus status = MapStatus::OK;
                m = AddEntry(c, u, src, heap_reserve, status);
                if (m == kUnmapped) {
                    return {i, status};
                }
                out = reinterpret_cast<uint16_t *>(buf + L.data_off[c]) + rows;
            }
            remap[src] = m;
        }
        out[i] = static_cast<uint16_t>(m);
    }
    return {n, MapStatus::OK};
}

idx_t BlockWriter::Append(const UnifiedVectorFormat *formats, const sel_t *sel, idx_t start, idx_t count,
                          const Vector *vectors) {
    auto &w = *impl_;
    if (count == 0) {
        return 0;
    }
    const sel_t *psel = sel ? sel + start : nullptr;
    const idx_t base = sel ? 0 : start;
    if (w.rows == 0) {
        w.Start(formats, vectors, psel, base, count);
    }
    idx_t n;
    uint64_t heap, space;
    for (;;) {
        n = std::min<idx_t>(count, w.capacity - w.rows);
        heap = w.FlatHeapBytes(formats, psel, base, n);
        space = w.buf_size - w.heap_end - w.dict_bytes;
        if ((n < count || heap > space) && w.budget < w.max_bytes) {
            w.Grow();
            continue;
        }
        if (n == 0) {
            return 0; // full
        }
        if (heap > space) {
            n = w.FitRows(formats, psel, base, n, space);
            if (n == 0 && w.rows > 0) {
                return 0; // full
            }
            if (n == 0) { // a single row larger than the block: grow the buffer to hold it
                n = 1;
                const uint64_t need = w.heap_end + w.dict_bytes + w.row_heap[0];
                auto *grown = static_cast<data_ptr_t>(std::realloc(w.buf, need));
                if (!grown) {
                    throw std::bad_alloc();
                }
                w.buf = grown;
                w.buf_size = need;
            }
            heap = w.FlatHeapBytes(formats, psel, base, n);
        }
        // Dictionary columns: map the rows, possibly fewer (the block then ends here).
        bool regrow = false;
        for (uint32_t c : w.dict_cols) {
            auto [mapped, status] = w.MapDictionary(c, formats[c], vectors[c], psel, base, n, heap);
            if (status == Impl::MapStatus::SPACE && w.budget < w.max_bytes) {
                regrow = true;
                break;
            }
            if (status == Impl::MapStatus::INCOMPATIBLE || status == Impl::MapStatus::ENTRIES) {
                w.flat_only[c] = true; // don't end this writer's blocks early again
            }
            n = std::min(n, mapped);
        }
        if (regrow) {
            w.Grow();
            continue;
        }
        break;
    }
    if (n == 0) {
        return 0; // full
    }
    const auto &L = w.L;
    for (uint32_t c = 0; c < L.width.size(); c++) {
        if (w.enc[c].dict) {
            continue;
        }
        const auto &u = formats[c];
        const uint32_t width = L.width[c];
        data_ptr_t dst = w.buf + L.data_off[c] + size_t(w.rows) * width;
        if (w.schema.columns[c].type.id == TypeId::VARCHAR) {
            CopyStrings(w.buf, reinterpret_cast<string_t *>(dst), u, psel, base, n, w.heap_end);
        } else if (w.copy[c]) {
            w.copy[c](dst, u.data, psel, VectorSel(u), base, n);
        } else {
            const sel_t *usel = VectorSel(u);
            for (idx_t i = 0; i < n; i++) {
                const idx_t r = psel ? psel[i] : base + i;
                std::memcpy(dst + size_t(i) * width, u.data + size_t(usel ? usel[r] : r) * width, width);
            }
        }
        if (L.valid_off[c] != 0) {
            CopyNulls(reinterpret_cast<validity_t *>(w.buf + L.valid_off[c]), u, psel, base, w.rows, n);
        }
    }
    w.rows += n;
    return n;
}

idx_t BlockWriter::Rows() const { return impl_->rows; }

// Lays the block out with its dictionaries (1-byte indices where they fit) in an exact-size buffer.
DataBuffer BlockWriter::Impl::FinishDictionaryBlock(uint64_t heap_size) {
    std::vector<ColumnEncoding> final_enc = enc;
    for (uint32_t c : dict_cols) {
        const uint32_t entries = dicts[c].entries + 1; // + NULL
        final_enc[c] = {true, entries <= 256 ? 1u : 2u, entries};
    }
    const BlockLayout C = ComputeLayout(schema, rows, heap_size, &final_enc);
    data_ptr_t dst = AllocateBlock(C.total);
    ZeroGaps(dst, C, rows);
    WriteBlockHeader(dst, schema, C, rows, heap_size);
    MoveRows(dst, C, buf, L, rows, heap_size, flat_varchar);
    const int64_t delta = int64_t(C.heap_off) - int64_t(L.heap_off);
    for (uint32_t c = 0; c < C.width.size(); c++) {
        if (C.valid_off[c] != 0) {
            TrimValidity(reinterpret_cast<validity_t *>(dst + C.valid_off[c]), rows);
        }
    }
    for (uint32_t c : dict_cols) {
        DictColumn &d = dicts[c];
        const auto *in = reinterpret_cast<const uint16_t *>(buf + L.data_off[c]);
        const uint32_t null_index = d.entries;
        if (C.width[c] == 1) {
            auto *out = dst + C.data_off[c];
            for (idx_t r = 0; r < rows; r++) {
                out[r] = static_cast<uint8_t>(in[r] == kNullIndex ? null_index : in[r]);
            }
        } else {
            auto *out = reinterpret_cast<uint16_t *>(dst + C.data_off[c]);
            for (idx_t r = 0; r < rows; r++) {
                out[r] = in[r] == kNullIndex ? static_cast<uint16_t>(null_index) : in[r];
            }
        }
        const uint32_t vw = C.value_width[c];
        data_ptr_t values = dst + C.dict_off[c];
        std::memcpy(values, d.values.data(), size_t(d.entries) * vw);
        std::memset(values + size_t(d.entries) * vw, 0, vw); // the NULL entry
        if (schema.columns[c].type.id == TypeId::VARCHAR && delta != 0) {
            RebaseStrings(reinterpret_cast<string_t *>(values), d.entries, delta);
        }
        d.sources.clear(); // releases the input dictionaries
    }
    return DataBuffer(dst, C.total, true);
}

DataBuffer BlockWriter::Finish() {
    auto &w = *impl_;
    const uint64_t heap_size = w.heap_end - w.L.heap_off;
    if (w.rows > 0) {
        if (!w.flat_varchar.empty()) {
            w.heap_per_row = double(heap_size - w.dict_heap) / double(w.rows);
        }
        if (!w.dict_cols.empty()) {
            w.dict_per_row = double(w.dict_bytes + w.dict_heap) / double(w.rows);
        }
    }
    const uint32_t ncol = static_cast<uint32_t>(w.L.width.size());
    DataBuffer out;
    if (!w.dict_cols.empty()) {
        out = w.FinishDictionaryBlock(heap_size);
    } else if (w.rows == w.capacity) {
        // Full: the block is already in its final layout.
        for (uint32_t c = 0; c < ncol; c++) {
            if (w.L.valid_off[c] != 0) {
                TrimValidity(reinterpret_cast<validity_t *>(w.buf + w.L.valid_off[c]), w.rows);
            }
        }
        BlockLayout L = w.L;
        L.total = w.heap_end;
        WriteBlockHeader(w.buf, w.schema, L, w.rows, heap_size);
        out = DataBuffer(std::exchange(w.buf, nullptr), w.heap_end, true);
        w.buf_size = 0;
    } else {
        // Short of its capacity: compact into an exact-size block (the buffer is reused).
        const BlockLayout C = ComputeLayout(w.schema, w.rows, heap_size);
        data_ptr_t dst = AllocateBlock(C.total);
        ZeroGaps(dst, C, w.rows);
        WriteBlockHeader(dst, w.schema, C, w.rows, heap_size);
        MoveRows(dst, C, w.buf, w.L, w.rows, heap_size, w.varchar_cols);
        for (uint32_t c = 0; c < ncol; c++) {
            if (C.valid_off[c] != 0) {
                TrimValidity(reinterpret_cast<validity_t *>(dst + C.valid_off[c]), w.rows);
            }
        }
        out = DataBuffer(dst, C.total, true);
    }
    w.rows = 0;
    return out;
}

bool CarriesDictionary(const Vector &v) {
    if (v.GetVectorType() != duckdb::VectorType::DICTIONARY_VECTOR) {
        return false;
    }
    // Only dictionaries with an id: DuckDB's promise that the dictionary recurs unchanged. (A slice
    // of a flat chunk is a dictionary too, but over a buffer its producer may refill.)
    const auto size = duckdb::DictionaryVector::DictionarySize(v);
    return size.IsValid() && size.GetIndex() <= kMaxCarriedDictionary &&
           !duckdb::DictionaryVector::DictionaryId(v).empty() &&
           duckdb::DictionaryVector::Child(v).GetVectorType() == duckdb::VectorType::FLAT_VECTOR;
}

uint64_t VarcharHeapBytes(const Vector &vec, const sel_t *sel, idx_t count) {
    UnifiedVectorFormat u;
    vec.ToUnifiedFormat(u);
    return HeapBytes(u, sel, 0, count);
}

uint64_t VarcharHeapBytes(const UnifiedVectorFormat &vec, const sel_t *sel, idx_t count) {
    return HeapBytes(vec, sel, 0, count);
}

} // namespace plume::memory
