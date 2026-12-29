# Benchmark harness (`plume_bench`)

Config-driven runner for TPC-H/TPC-DS-style SQL queries against a Dandelion instance. Built directly on `core` (reuses `CompileQuery` + the dandelion API), so it measures both planning time (compile) and execution time (invocation) in one
binary.

## Running

```bash
# run from build directory
./benchmarks/plume_bench <path-to-config>
```

Multiple configs run in sequence. Each suite keeps its configs and checksums under `<suite>/config/`. A config with no `dandelionUrl` compiles every query (planning time only) and skips invocation.

## Queries

Plain `.sql` files under `<suite>/queries/`, referencing tables as `[table]` placeholders resolved at run time against the config's data source — a bracket-list of split files when `tableNumFiles[table] > 1`, else a single path.

## Benchmark Types

- **single** — each query in `queries`, repeated `repetitions` times.
- **throughput** — one `query` fired at each `rpsValues` rate for `durationSec`
  seconds, no backpressure; reports successful req/s per rate.
- **trace** — replay a redshift-style trace CSV (`arrival_timestamp,query,
  scale_factor`) at its recorded offsets; `scaleFactors` maps each label to a
  data source.

## Config schema

| Key | Description |
|-|-|
| `queries` / `queryStoragePrefix` | Query file names / directory (single mode). |
| `tablePathPrefix` / `tablePathSuffix` / `tableNumFiles` | How `[table]` resolves to file path(s). |
| `dandelionUrl` / `requestTimeout` | Instance to invoke / per-request timeout (empty URL => compile only). |
| `resultsPrefix` | Output directory for result files (empty => console only). |
| `preAggregate`, `projectionPushdown`, `filterPushdown` | `CompileQuery` converter toggles (default on). |
| `maxSplits`, `targetRowsPerSplit`, `maxRegionSize` | `CompileQuery` converter split tuning. |
| `coalesceDistance` | Maximum byte gap between parquet range requests that are merged into one. |
| `dynamicFilter` | Enables dynamic filters (default on). |
| `dynamicFilterMaxMatchFraction`, `dynamicFilterSelectivityThreshold` | Estimated selectivity a transfer must reach (share of the key's distinct values / of the target's rows). |
| `dynamicFilterMaxRowgroupCoverage` | Mean row-group key-range coverage up to which a filter prunes in `pq_prepare` (prune mode). |
| `dynamicFilterMaxValues`, `dynamicFilterBloomBitsPerKey`, `dynamicFilterMaxBloomBytes` | Filter sizing: exact key set limit, Bloom bits per key, Bloom size cap. |
| `dynamicFilterMaxChainDepth` | Maximum length of a chain of dynamic filters. |
| `adaptive`, `maxPlanningRounds`, `adaptivePolicy` | Adaptive multi-round planning (default off; `adaptivePolicy`: `scans_first` or `emit_all`). |
| `adaptiveSubtrees` | Plans independent subtrees by a planner call each, so they don't wait for each other (default on). |
| `scaleFactor` | Scale-factor label used to look up expected checksums (trace mode uses its own column). |
| `runTag` | Label written to the run file that groups runs on the dashboard (default: `adaptive`/`static`). |
| `suite` | Suite label for the run file (default: parent dir name of `queryStoragePrefix`, e.g. `tpch`). |
| `checksumFile` | Path to checksum file for correctness checking (empty => no checks, see Correctness Checking below). |
| `benchmarkConfig` | Type-specific settings (see Benchmark types). |

## Correctness Checking

With `checksumFile` set, every result is checked against a precomputed, order-independent checksum (a wraparound sum of DuckDB's per-row `hash()`).

Generate checksums offline, against the exact DuckDB version `external/duckdb` pins (`hash()` has no cross-version stability guarantee):

```bash
pip install -r runner/scripts/requirements.txt
python3 runner/scripts/generate_checksums.py tpch/config/local_single_sf10.json
```

## Output

A per-query summary table on the console. With `resultsPrefix` set, also writes `planning.txt`, `timings.txt` (latencies, or per-rps runs for a throughput sweep) and `runs/<runId>.json` (everything above plus run metadata and the planner config; one file per run) under that directory, plus, per query, `<query>.ddsl` (the Dandelion composition) and `<query>.sql` (the SQL it was compiled from, with the table placeholders resolved), and `traces.plmt.gz` (gzip-compressed binary Dandelion execution traces) if Dandelion returned traces. Trace benchmarks further output a `trace_results.txt` file.
