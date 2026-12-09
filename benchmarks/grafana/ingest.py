#!/usr/bin/env python3
"""Load plume_bench run files into the benchmark database for Grafana.

Usage:
    python3 ingest.py [--watch] <run file | results dir>...

plume_bench writes one file per run to <resultsPrefix>/runs/<runId>.json.
Directories are searched recursively for those (and for legacy results.json
files), so pointing this at the root of all result dirs (e.g. ~/plume_results)
ingests everything. Re-ingesting a run replaces it, so this is safe to run
repeatedly.

With --watch, the paths are polled and new or changed run files are ingested
as they appear; runs already in the database are skipped on startup. This is
what the `ingester` service in docker-compose.yml runs.

The database is taken from $PLUME_BENCH_DB (default matches docker-compose.yml).
"""

import argparse
import json
import os
import sys
import time
from pathlib import Path

import psycopg
from psycopg.types.json import Jsonb

DEFAULT_DSN = "postgresql://plume:plume@127.0.0.1:5433/plume_bench"
SCHEMA = Path(__file__).resolve().parent / "schema.sql"
SUPPORTED_SCHEMA_VERSION = 1


def log(*args, err=False):
    print(*args, file=sys.stderr if err else sys.stdout, flush=True)


def find_results(paths, warn=True):
    for p in map(Path, paths):
        p = p.expanduser()
        if p.is_dir():
            found = set(p.glob("**/runs/*.json")) | set(p.rglob("results.json"))
            yield from sorted(f for f in found if not f.name.startswith("."))
        elif p.is_file():
            yield p
        elif warn:
            log(f"warning: '{p}' does not exist, skipping", err=True)


def ingest(cur, path, doc):
    version = doc.get("schemaVersion")
    if version != SUPPORTED_SCHEMA_VERSION:
        raise ValueError(f"unsupported schemaVersion {version!r}")

    run_id = doc["runId"]
    planner = doc.get("plannerConfig", {})

    # Replace any earlier ingest of the same run (cascades to child tables).
    cur.execute("DELETE FROM runs WHERE run_id = %s", (run_id,))
    cur.execute(
        """
        INSERT INTO runs (run_id, started_at, finished_at, host, config_name, config_path, suite, tag,
                          benchmark_type, scale_factor, dandelion_url, results_dir, adaptive,
                          adaptive_policy, planner_config, bench_config)
        VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s)
        """,
        (
            run_id,
            doc["startedAt"],
            doc["finishedAt"],
            doc.get("host", ""),
            doc.get("configName", ""),
            doc.get("configPath", ""),
            doc.get("suite") or "n/a",
            doc.get("tag", ""),
            doc["benchmarkType"],
            # Trace runs mix scale factors; keep the label non-empty so dashboard filters match it.
            doc.get("scaleFactor") or ("mixed" if doc["benchmarkType"] == "trace" else "n/a"),
            doc.get("dandelionUrl", ""),
            str(path.parent),
            bool(planner.get("adaptive", False)),
            planner.get("adaptivePolicy", "") if planner.get("adaptive") else "",
            Jsonb(planner),
            Jsonb(doc.get("benchmarkConfig", {})),
        ),
    )

    samples = []
    for inv in doc.get("invocations", []):
        latencies = inv.get("latenciesMs", [])
        cur.execute(
            """
            INSERT INTO queries (run_id, query, planning_ms, num_invocations, num_ok,
                                 checksum_failures, has_checksum)
            VALUES (%s, %s, %s, %s, %s, %s, %s)
            """,
            (
                run_id,
                inv["name"],
                inv["planningMs"],
                inv.get("numInvocations", 0),
                len(latencies),
                inv.get("checksumFailures", 0),
                bool(inv.get("hasChecksum", False)),
            ),
        )
        # runStarts holds the sample index at which each sub-run after the first begins.
        boundaries = inv.get("runStarts", [])
        sub_run = 0
        for seq, latency in enumerate(latencies):
            while sub_run < len(boundaries) and seq >= boundaries[sub_run]:
                sub_run += 1
            samples.append((run_id, inv["name"], seq, sub_run, latency))

    if samples:
        cur.executemany(
            "INSERT INTO samples (run_id, query, seq, sub_run, latency_ms) VALUES (%s, %s, %s, %s, %s)",
            samples,
        )

    tput = [
        (run_id, i, r["rps"], r["ok"], r["failed"], r["durationS"])
        for i, r in enumerate(doc.get("throughputRuns", []))
    ]
    if tput:
        cur.executemany(
            """
            INSERT INTO throughput_runs (run_id, sub_run, target_rps, ok, failed, duration_s)
            VALUES (%s, %s, %s, %s, %s, %s)
            """,
            tput,
        )
    return run_id, len(samples)


def connect(dsn):
    # autocommit: each run is ingested in its own explicit conn.transaction() block.
    conn = psycopg.connect(dsn, autocommit=True)
    conn.execute(SCHEMA.read_text())
    return conn


def ingest_file(conn, path, skip_existing=False):
    """Ingests one run file. Returns True on success (or skip), False on a bad file.

    Connection-level errors (psycopg.OperationalError) propagate so the caller can reconnect.
    """
    try:
        doc = json.loads(path.read_text())
        if skip_existing:
            row = conn.execute("SELECT 1 FROM runs WHERE run_id = %s", (doc.get("runId"),)).fetchone()
            if row:
                return True
        with conn.transaction(), conn.cursor() as cur:
            run_id, n = ingest(cur, path, doc)
        log(f"ingested {run_id} ({n} samples) from {path}")
        return True
    except psycopg.OperationalError:
        raise
    except (OSError, ValueError, KeyError, psycopg.Error) as e:
        log(f"error: {path}: {e}", err=True)
        return False


def watch(paths, dsn, interval):
    log(f"watching {', '.join(paths)} every {interval}s")
    seen = {}  # path -> mtime of the last ingest attempt
    conn = None
    while True:
        try:
            if conn is None or conn.closed:
                conn = connect(dsn)
            first_pass = not seen
            for path in find_results(paths, warn=False):
                try:
                    mtime = path.stat().st_mtime_ns
                except FileNotFoundError:
                    continue
                if seen.get(path) == mtime:
                    continue
                # On the first scan, don't re-ingest everything that is already in the DB.
                # Bad files are also marked seen so they are retried only once they change.
                ingest_file(conn, path, skip_existing=first_pass)
                seen[path] = mtime
        except psycopg.OperationalError as e:
            log(f"database unavailable ({e}), retrying in {interval}s", err=True)
            if conn is not None:
                conn.close()
            conn = None
        time.sleep(interval)


def main():
    ap = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    ap.add_argument("paths", nargs="+", help="run files or directories to search")
    ap.add_argument("--dsn", default=os.environ.get("PLUME_BENCH_DB", DEFAULT_DSN))
    ap.add_argument("--watch", action="store_true", help="keep polling the paths and ingest new runs")
    ap.add_argument("--interval", type=float, default=5.0, help="poll interval in seconds for --watch")
    args = ap.parse_args()

    if args.watch:
        try:
            watch(args.paths, args.dsn, args.interval)
        except KeyboardInterrupt:
            return 0

    files = list(find_results(args.paths))
    if not files:
        log("no run files found", err=True)
        return 1

    with connect(args.dsn) as conn:
        failures = sum(not ingest_file(conn, path) for path in files)
    return 1 if failures else 0


if __name__ == "__main__":
    sys.exit(main())
