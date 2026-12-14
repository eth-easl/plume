#pragma once

#include "stage_runner.hpp"

#include "plume/common/result.hpp"

#include <cstdint>
#include <map>
#include <string>
#include <utility>

namespace plume::ubench {

// Per (stage, column) size statistics of the blocks a stage emitted, comparing today's flat
// layout with a per-block dictionary encoding of the column (computed by counting the distinct
// values of every block).
struct ColumnBlockStats {
    std::string name;
    uint8_t type_id = 0;
    uint32_t width = 0;
    uint64_t blocks = 0;
    uint64_t rows = 0;
    uint64_t distinct = 0;       // summed per-block distinct counts (NULLs excluded)
    uint64_t data_bytes = 0;     // flat: rows * width
    uint64_t validity_bytes = 0; // stored validity masks
    uint64_t heap_bytes = 0;     // flat: VARCHAR heap bytes (long strings, once per row)
    uint64_t dict_heap_bytes = 0; // dictionary: VARCHAR heap bytes of the distinct long strings
    // Dictionary encoding of every block (indices + dictionary values + its heap), with 4-byte
    // (sel_t, zero-copy import) and with the narrowest (1/2/4-byte) indices.
    uint64_t dict4_bytes = 0;
    uint64_t dictmin_bytes = 0;
    // Per block, the cheaper of flat and dictionary (what an adaptive writer would produce).
    uint64_t adaptive4_bytes = 0;
    uint64_t adaptivemin_bytes = 0;
    uint64_t adaptive4_dict_blocks = 0; // blocks for which the dictionary (4-byte) wins
    // Timings (single-threaded, per column over the finished block): copying the flat column
    // (the data array, VARCHAR long strings into a heap), and a hash-based dictionary encoder
    // over the same values that gives up once the block has more than
    // min(65535, rows / 2) distinct values (then the flat copy is still needed).
    uint64_t copy_ns = 0;
    uint64_t encode_ns = 0;
    uint64_t encode_abort_ns = 0; // part of encode_ns spent on blocks that gave up
    uint64_t encode_aborted_blocks = 0;

    uint64_t FlatBytes() const { return data_bytes + validity_bytes + heap_bytes; }
};

struct StageBlockStats {
    uint32_t partitions = 0;
    uint64_t blocks = 0;
    uint64_t total_bytes = 0; // the blocks' sizes, headers included
    std::map<uint32_t, ColumnBlockStats> columns;
};

// Adds the blocks of one stage output to `stats`. Must run before a consumer imports the blocks
// (import swizzles VARCHAR offsets in place).
Result<void> AnalyzeStageOutput(const PartitionedBlocks &out, StageBlockStats &stats);

// Writes `<prefix>.blocks.csv` (one row per stage and column) and `<prefix>.vectors.csv` (the
// output operator's vector types, from the trace), and prints a per-stage summary to stderr.
Result<void> WriteBlockStats(const std::map<int, StageBlockStats> &stats, const std::string &plan_name,
                             const std::string &prefix, bool quiet);

} // namespace plume::ubench
