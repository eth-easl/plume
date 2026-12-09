-- Schema for plume_bench results (populated by ingest.py from runs/<runId>.json files).
-- Applied automatically by the postgres container on first start; ingest.py also
-- applies it (idempotently) so an existing database picks up new objects.

CREATE TABLE IF NOT EXISTS runs (
    run_id          text PRIMARY KEY,
    started_at      timestamptz NOT NULL,
    finished_at     timestamptz NOT NULL,
    host            text NOT NULL DEFAULT '',
    config_name     text NOT NULL,
    config_path     text NOT NULL DEFAULT '',
    suite           text NOT NULL DEFAULT '',
    tag             text NOT NULL DEFAULT '',
    benchmark_type  text NOT NULL,
    scale_factor    text NOT NULL DEFAULT '',
    dandelion_url   text NOT NULL DEFAULT '',
    results_dir     text NOT NULL DEFAULT '',
    adaptive        boolean NOT NULL DEFAULT false,
    adaptive_policy text NOT NULL DEFAULT '',
    planner_config  jsonb NOT NULL DEFAULT '{}',
    bench_config    jsonb NOT NULL DEFAULT '{}',
    -- What the dashboard groups and compares by: the config's runTag if set,
    -- otherwise the planning mode.
    variant         text GENERATED ALWAYS AS (
        COALESCE(NULLIF(tag, ''), CASE WHEN adaptive THEN 'adaptive' ELSE 'static' END)
    ) STORED,
    ingested_at     timestamptz NOT NULL DEFAULT now()
);

CREATE INDEX IF NOT EXISTS runs_started_at_idx ON runs (started_at);

-- One row per compiled query invocation of a run.
CREATE TABLE IF NOT EXISTS queries (
    run_id            text NOT NULL REFERENCES runs (run_id) ON DELETE CASCADE,
    query             text NOT NULL,
    planning_ms       bigint NOT NULL,
    num_invocations   integer NOT NULL,
    num_ok            integer NOT NULL,
    checksum_failures integer NOT NULL,
    has_checksum      boolean NOT NULL,
    PRIMARY KEY (run_id, query)
);

-- One row per successful invocation (latency sample).
-- sub_run indexes throughput_runs for rps sweeps; 0 otherwise.
CREATE TABLE IF NOT EXISTS samples (
    run_id     text NOT NULL,
    query      text NOT NULL,
    seq        integer NOT NULL,
    sub_run    integer NOT NULL,
    latency_ms bigint NOT NULL,
    PRIMARY KEY (run_id, query, seq),
    FOREIGN KEY (run_id, query) REFERENCES queries (run_id, query) ON DELETE CASCADE
);

-- One row per rps step of a throughput sweep.
CREATE TABLE IF NOT EXISTS throughput_runs (
    run_id     text NOT NULL REFERENCES runs (run_id) ON DELETE CASCADE,
    sub_run    integer NOT NULL,
    target_rps double precision NOT NULL,
    ok         integer NOT NULL,
    failed     integer NOT NULL,
    duration_s double precision NOT NULL,
    PRIMARY KEY (run_id, sub_run)
);

-- Numeric sort key for query names ("q2" < "q10", "q6_sf1" -> 6).
CREATE OR REPLACE FUNCTION query_order(q text) RETURNS integer
    LANGUAGE sql IMMUTABLE AS $$ SELECT substring(q FROM '^\D*(\d+)')::integer $$;
