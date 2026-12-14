# Input/Ouput data

A **block** is one contiguous, self-describing, DuckDB-native columnar chunk: POD, little-endian, with 16-byte-aligned data regions.

  ```
  ┌───────────────────────────┐
  │ BlockHeader (64B)         │  magic, format_version, column_count, row_count,
  │                           │  total_size, and the schema/names/heap offsets
  ├───────────────────────────┤
  │ ColumnDescriptor[ncol]    │  ColumnDescriptor: type_id, decimal width/scale, flags,
  │  (32B each)               │  name (offset+len into the names blob), data_offset, 
  │                           │  validity_offset (0 -> all-valid, no mask stored)
  ├───────────────────────────┤
  │ names blob (UTF-8)        │  UTF-8 column names
  ├───────────────────────────┤
  │ per-column regions:       │  for each column: its data array (16-byte aligned),
  │   data, then validity     │  followed by its validity bitmask (8-bit aligned, if nullable)
  │   (each region aligned)   │
  ├───────────────────────────┤
  │ varchar heap              │  bytes of VARCHAR values too long to inline (>12 bytes),
  │                           │  referenced by an in-block offset
  └───────────────────────────┘
  ```

## Dictionary-encoded columns

Any column of a block (`format_version` 2, `kFormatVersion`) may be dictionary-encoded. Such a
column's descriptor has `kColDictionary` set and:

- `data_offset`: one index per row, 2 bytes (`uint16_t`), or 1 byte with `kColIndex8`;
- `validity_offset`: the dictionary, `dict_size` values laid out like a flat column's data (VARCHAR
  `string_t`s with long strings in the varchar heap), followed by a NULL entry at index `dict_size`;
- no validity mask: a NULL row references the NULL entry.

`BlockWriter` only writes them with `allow_dictionary`, for columns whose input carries a small
DuckDB dictionary with an id (see `memory::CarriesDictionary`). Import returns them as
`DICTIONARY_VECTOR`s over the dictionary in the block.
