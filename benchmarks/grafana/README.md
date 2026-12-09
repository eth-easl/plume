# Benchmark dashboard (Grafana)

Postgres + Grafana stack for browsing `plume_bench` results and comparing runs, e.g. adaptive vs static planning.

```
plume_bench ──> <resultsPrefix>/runs/<runId>.json ──ingester (ingest.py --watch)──> Postgres ──> Grafana
```

`plume_bench` stays free of any DB dependency: it writes one JSON file per run to `<resultsPrefix>/runs/`. The `ingester` service watches the results directory and loads new runs into Postgres within a few seconds.

## Usage

```bash
# 1. start the stack once (Grafana on http://localhost:3000, Postgres on localhost:5433);
#    PLUME_RESULTS_DIR is the root under which your configs' resultsPrefix dirs live
PLUME_RESULTS_DIR=~/plume_results docker compose -f benchmarks/grafana/docker-compose.yml up -d --build

# 2. run benchmarks as usual (resultsPrefix must be under PLUME_RESULTS_DIR); results appear on the dashboard
./benchmarks/plume_bench static.json adaptive.json
```

Check what the ingester picked up with `docker compose -f benchmarks/grafana/docker-compose.yml logs -f ingester`. Create `PLUME_RESULTS_DIR` before starting the stack, otherwise Docker creates it owned by root.

Grafana opens on the dashboard with anonymous read access; log in as `admin`/`admin` to edit. Override ports with `PLUME_BENCH_GRAFANA_PORT` / `PLUME_BENCH_DB_PORT`, and the poll interval with `PLUME_BENCH_INGEST_INTERVAL` (seconds, default 5).

The run files are the source of truth: each run keeps its own file, so nothing is lost if the stack is down while benchmarking. The ingester catches up on start, skipping runs already in the DB. To rebuild the DB from scratch, `down -v` and `up` again.

### Manual ingest

For runs outside `PLUME_RESULTS_DIR` (e.g. copied from another machine), or without the ingester:

```bash
pip install -r benchmarks/grafana/requirements.txt
python3 benchmarks/grafana/ingest.py path/to/results   # dirs are searched recursively; re-ingesting a run replaces it
```

`ingest.py` connects to `PLUME_BENCH_DB` (or `--dsn`), defaulting to the stack's Postgres on localhost. It also accepts `--watch`. Alternatively, `rsync` remote results into `PLUME_RESULTS_DIR` and let the ingester pick them up.

## Comparing variants

Each run gets a **variant**: the config's `runTag` if set, otherwise `adaptive` / `static` from the `adaptive` planner flag. To compare adaptive vs static, run two configs that differ only in `"adaptive": true` (and point them to different `resultsPrefix`es). To compare anything else (a dynamic filter setting, a commit, a policy), give each config a `runTag`.

Pick **Baseline** and **Candidate** at the top of the dashboard. The other filters (suite, scale factor, type, time range, runs) decide which runs are included. Several runs of the same variant are pooled.

| Section | Shows |
|-|-|
| Comparison | geomean speedup, total execution/planning, faster/slower counts, speedup per query, per-query table |
| Per-query breakdown | mean latency and planning time per query for all selected variants; latency distribution (p50/p95/stddev/cv) |
| History | total latency/planning per run over time; run list with failure and checksum failure counts |
| Throughput sweeps | achieved req/s, failure rate and p50/p99 latency per target rps (collapsed) |

Each run's full planner config is stored as `runs.planner_config` (jsonb), so you can query it ad hoc, e.g. `WHERE planner_config->>'adaptivePolicy' = 'emit_all'`.

## Files

| File | Purpose |
|-|-|
| `docker-compose.yml` | the stack (Postgres, ingester, Grafana); data lives in the `plume-bench_pgdata` volume (`down -v` drops it) |
| `schema.sql` | tables `runs`, `queries`, `samples`, `throughput_runs` |
| `ingest.py` | run files → Postgres, one-shot or `--watch` |
| `provisioning/` | Grafana datasource + dashboard provider |
| `dashboards/plume-benchmarks.json` | the dashboard; UI edits are lost on restart, so export changes here via *Share → Export* |
