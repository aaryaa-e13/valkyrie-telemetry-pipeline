"""OPTIMIZE and VACUUM of the lake's Delta tables (Phase 3 slice 6a, D3.11).

Run by the laptop wrapper `e2e/maintenance_run.py` (`make optimize`, `make vacuum-dry`,
`make vacuum`) in the read-write `spark-batch` container. On the live lake the wrapper
first checks the preconditions (job stopped, caught up, no incomplete replay or gold run)
and takes BOTH leases (`writer.lease`, `gold.lease`) with one token; this job then checks
that both are held by that token. On a copy of the lake (any `--lake` other than
/data/lake) no lease is needed.

Operations (one JSON log line `maintenance table` per table, then `maintenance done`):
    optimize        OPTIMIZE; the rows at the new version must equal the rows at the
                    version before (EXCEPT ALL both ways, map columns as JSON)
    vacuum-dry      VACUUM ... RETAIN H HOURS DRY RUN: the files it would delete
                    (relative to the table); writes nothing (D3.2 P5)
    vacuum          VACUUM ... RETAIN H HOURS (CONFIRM=1 in the Makefile); never the two
                    gold tables (their VACUUM commits would trip R13g, pin V4, Q3 A).
                    Needs --allowed, the wrapper's checked list for this run (owner,
                    2026-12-16): first Delta's DRY RUN of EVERY named table, right before
                    the VACUUMs; a listed file not in that list refuses the run (exit 2,
                    nothing deleted). No VACUUM starts after the list's `valid_until`
    check-versions  every version 0..latest: the rows Spark READS (every file opened, not
                    the stats answer of count()) == the Delta log's count (stdlib
                    `reconcile` of the commits up to it); reads old versions, so the
                    session allows recorded-cut reads (D1 A)
    log-protect     (Phase 4 slice 1, D4.0 D1) per table: if its JSON log does not already
                    say delta.enableExpiredLogCleanup = false, one ALTER TABLE ... SET
                    TBLPROPERTIES setting it (a metadata-only commit); a protected table
                    is skipped, so a re-run after a kill never ALTERs a table twice. Both
                    leases are checked in ANY lake for this op, a copy's too (plan M2)

Log protection (Phase 4, D4.1): optimize and vacuum refuse (exit 2, before Spark starts)
while a named table's JSON log does not say delta.enableExpiredLogCleanup = false, as the
streaming job, gold and replay do: a commit they write could otherwise be followed by a
checkpoint and Delta's log cleanup. vacuum-dry and check-versions write no commit;
log-protect is the op that sets the property.

Retention is never below 168 hours (refused here, and by Delta itself, P5). The listing
parallelism is 2 (P5: Delta's default of 10,000 tasks made a 6-file table take 371 s).

Exit codes: 0 done; 1 an unexpected failure or a check failed; 2 refused before any write.

    python -m streaming.maintenance --op vacuum-dry --tables control,late --token mt-...
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import sys
import time
from collections.abc import Callable, Mapping, Sequence
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse

from common import delta_log
from common.logging_setup import setup_logging
from streaming import lease
from streaming import log_protection as lp

log = logging.getLogger("streaming.maintenance")

EXIT_OK, EXIT_FAILED, EXIT_REFUSED = 0, 1, 2
LIVE_LAKE = "/data/lake"
MIN_RETAIN_HOURS = 168
LISTING_PARALLELISM = "spark.sql.sources.parallelPartitionDiscovery.parallelism"
OPS = ("optimize", "vacuum-dry", "vacuum", "check-versions", "log-protect")

TABLES: dict[str, str] = {
    "bronze": "bronze/game_events",
    "silver": "silver/game_events",
    "late": "silver/late_events",
    "dlq": "silver/dead_letter",
    "control": "_control/silver_batches",
    "resolutions": "_control/dlq_resolutions",
    "replays": "_control/replays",
    "gold_runs": "gold/_runs",
    "match_results": "gold/match_results",
    "champion_patch_stats": "gold/champion_patch_stats",
}
NEVER_VACUUM = ("match_results", "champion_patch_stats")     # Q3 A: R13g (pin V4)
DEFAULT_TABLES = {
    "optimize": ("silver", "control"),                        # Q1 A
    "vacuum-dry": tuple(TABLES),
    "vacuum": (),                                             # always named explicitly
    "check-versions": (),
    "log-protect": tuple(TABLES),                             # every table (D4.0, D1)
}
PROTECTION_CHECKED_OPS = ("optimize", "vacuum")             # the ops that commit (D4.1)
WRITER_LEASE = "_control/writer.lease"
GOLD_LEASE = "_control/gold.lease"


class Refused(Exception):
    """A precondition failed before any write."""


def parse_tables(op: str, text: str | None) -> list[str]:
    """The named tables, checked; the op's default when none are named."""
    names = [t.strip() for t in (text or "").split(",") if t.strip()] or list(DEFAULT_TABLES[op])
    if not names:
        raise Refused(f"--op {op} needs --tables (one or more of {', '.join(TABLES)})")
    unknown = [t for t in names if t not in TABLES]
    if unknown:
        raise Refused(f"unknown tables {unknown}; known: {', '.join(TABLES)}")
    if op == "vacuum" and (bad := [t for t in names if t in NEVER_VACUUM]):
        raise Refused(f"never VACUUM {bad}: its two VACUUM commits carry no gold txn, so R13g "
                      "would FAIL (slice 6 pin V4; D3.11 Q3 A)")
    if len(set(names)) != len(names):
        raise Refused(f"a table is named twice: {names}")
    return names


def check_retain(hours: int) -> int:
    if hours < MIN_RETAIN_HOURS:
        raise Refused(f"RETAIN {hours} HOURS is below {MIN_RETAIN_HOURS}: refused (VACUUM "
                      "never runs with less than Delta's 7-day default; D3.11)")
    return hours


def check_protected(op: str, names: Sequence[str], lake: str) -> None:
    """optimize and vacuum: every named table that exists must have Delta's log cleanup
    turned off in its JSON log (`log_protection.unprotected`, D4.1)."""
    if op not in PROTECTION_CHECKED_OPS:
        return
    if problems := lp.unprotected({n: f"{lake}/{TABLES[n]}" for n in names}):
        raise Refused(lp.refusal(f"maintenance {op}", problems))


def check_leases(lake: str, token: str, any_lake: bool = False) -> None:
    """On the live lake (with `any_lake`, on any lake) both leases must be held by this
    run's token."""
    if not any_lake and os.path.realpath(lake) != os.path.realpath(LIVE_LAKE):
        return
    for name in (WRITER_LEASE, GOLD_LEASE):
        try:
            lease.check_held_by(Path(lake) / name, token)
        except lease.LeaseError as exc:
            raise Refused(f"{exc} (run maintenance through make optimize / make vacuum*)"
                          ) from None


def load_allowed(path: str | None, token: str, names: Sequence[str]
                 ) -> tuple[dict[str, set[str]], float]:
    """The wrapper's checked list for a real VACUUM: per table, the files it may delete, and
    `valid_until` (the wrapper checked every file that ages until then). Refused when the
    list is missing or unreadable, written for another run, or lacks a named table."""
    if not path:
        raise Refused("--op vacuum needs --allowed, the wrapper's checked list: run it "
                      "through make vacuum")
    try:
        doc = json.loads(Path(path).read_text(encoding="utf-8"))
        tables, until = doc["tables"], float(doc["valid_until"])
    except (OSError, ValueError, KeyError, TypeError) as exc:
        raise Refused(f"--allowed {path} does not read: {exc}") from None
    if doc.get("token") != token:
        raise Refused(f"--allowed {path} is for run {doc.get('token')!r}, not {token!r}")
    if missing := [t for t in names if t not in tables]:
        raise Refused(f"--allowed {path} has no list for {missing}")
    return {t: set(tables[t]) for t in names}, until


def not_allowed(listed: Mapping[str, Sequence[str]], allowed: Mapping[str, set[str]]
                ) -> list[str]:
    """`table: file` for each file Delta's DRY RUN listed that the checked list lacks."""
    return [f"{t}: {p}" for t, files in listed.items() for p in sorted(set(files) - allowed[t])]


def dry_run_before_vacuum(spark: Any, names: Sequence[str], lake: str, retain_hours: int,
                          allowed: Mapping[str, set[str]], valid_until: float,
                          clock: Callable[[], float] = time.time) -> dict[str, list[str]]:
    """Delta's DRY RUN of every table right before the real VACUUMs: each listed file must
    be in the checked list. Raises Refused (nothing deleted yet) otherwise, or when
    `valid_until` passed meanwhile. Returns each table's list."""
    listed: dict[str, list[str]] = {}
    for n in names:
        listed[n] = run_table(spark, "vacuum-dry", n, f"{lake}/{TABLES[n]}",
                              retain_hours).get("files", [])
        log.info("maintenance dry run before vacuum",
                 extra={"fields": {"table": n, "files": len(listed[n])}})
    if bad := not_allowed(listed, allowed):
        raise Refused(f"Delta's DRY RUN lists {len(bad)} files the checked list does not "
                      f"allow: {bad[:10]}")
    if clock() > valid_until:
        raise Refused("the checked list's valid_until passed during the dry runs: run make "
                      "vacuum again")
    return listed


def relative_to_table(table: str, path: str) -> str:
    """A path VACUUM DRY RUN printed (file:/... or /...) relative to the table's root."""
    p = unquote(urlparse(path).path if path.startswith("file:") else path)
    root = os.path.realpath(table).rstrip("/") + "/"
    real = os.path.realpath(p)
    if not real.startswith(root):
        raise ValueError(f"VACUUM listed {path}, outside table {table}")
    return real[len(root):]


def log_counts_by_version(table: str) -> list[int]:
    """Rows at every version 0..latest, from the Delta log alone (stdlib reconcile)."""
    commits = delta_log.read_commits(Path(table))
    if not commits or commits[0][0] != 0:
        raise delta_log.DeltaLogError(f"{table}: commit 0 is missing")
    out, so_far = [], []
    for c in commits:
        so_far.append(c)
        out.append(int(delta_log.reconcile(so_far)["records"]))
    return out


def read_rows(df: Any) -> int:
    """Rows counted by READING every file: a plain count() at a version is answered from
    the log's numRecords (slice 6 pin V1) and would not notice a deleted file."""
    from pyspark.sql import functions as F

    per_file = df.select(F.input_file_name().alias("f")).groupBy("f").count().collect()
    return int(sum(r["count"] for r in per_file))


def _comparable(df: Any) -> Any:
    from pyspark.sql import functions as F
    from pyspark.sql.types import MapType

    return df.select(*[F.to_json(f.name).alias(f.name) if isinstance(f.dataType, MapType)
                       else F.col(f.name) for f in df.schema.fields])


def run_table(spark: Any, op: str, name: str, table: str, retain_hours: int) -> dict[str, Any]:
    """One table: the op, its versions before and after, and what it found or did."""
    t0 = time.monotonic()
    v0 = delta_log.current_version(table)
    if v0 is None:
        return {"table": name, "path": table, "skipped": "no Delta table"}
    out: dict[str, Any] = {"table": name, "path": table, "version_before": v0}
    rd = spark.read.format("delta")
    if op == "optimize":
        before = _comparable(rd.option("versionAsOf", v0).load(table))
        m = spark.sql(f"OPTIMIZE delta.`{table}`").first()["metrics"]
        v1 = delta_log.current_version(table)
        after = _comparable(rd.option("versionAsOf", v1).load(table))
        out.update(files_removed=int(m["numFilesRemoved"]), files_added=int(m["numFilesAdded"]),
                   missing_after=before.exceptAll(after).count(),
                   extra_after=after.exceptAll(before).count(), rows=after.count())
    elif op == "vacuum-dry":
        rows = spark.sql(f"VACUUM delta.`{table}` RETAIN {retain_hours} HOURS DRY RUN").collect()
        out["files"] = sorted(relative_to_table(table, r[0]) for r in rows)
    elif op == "vacuum":
        spark.sql(f"VACUUM delta.`{table}` RETAIN {retain_hours} HOURS").collect()
    elif op == "log-protect":
        if lp.is_protected(table):
            out["skipped"] = "already protected"
        else:
            spark.sql(lp.alter_statement(table)).collect()
        out["protected_after"] = lp.is_protected(table)
    elif op == "check-versions":
        expected = log_counts_by_version(table)
        bad = []
        for v, n in enumerate(expected):
            try:
                got: Any = read_rows(rd.option("versionAsOf", v).load(table))
            except Exception as exc:  # noqa: BLE001 (a version that does not read)
                got = f"{type(exc).__name__}: {str(exc).strip()[:200]}"
            if got != n:
                bad.append({"version": v, "spark": got, "log": n})
        out.update(versions_checked=len(expected), mismatches=bad[:20],
                   mismatch_count=len(bad))
    out["version_after"] = delta_log.current_version(table)
    out["ms"] = int((time.monotonic() - t0) * 1000)
    return out


def table_failed(op: str, rec: dict[str, Any]) -> str | None:
    """Why a table's result fails its op's check, or None."""
    if op == "optimize" and (rec.get("missing_after") or rec.get("extra_after")):
        return (f"{rec['table']}: rows changed by OPTIMIZE (missing {rec['missing_after']}, "
                f"extra {rec['extra_after']})")
    if op == "check-versions" and rec.get("mismatch_count"):
        return f"{rec['table']}: {rec['mismatch_count']} versions read != the log's count"
    if op == "vacuum-dry" and rec.get("version_after") != rec.get("version_before"):
        return f"{rec['table']}: the dry run changed the version"
    if op == "log-protect":
        added = int(rec.get("version_after", -1)) - int(rec.get("version_before", -1))
        if not rec.get("protected_after") or added != (0 if rec.get("skipped") else 1):
            return (f"{rec['table']}: after log-protect the property reads "
                    f"protected={rec.get('protected_after')} with {added} new commit(s)")
    return None


def main(argv: Sequence[str] | None = None) -> int:
    setup_logging(os.environ.get("LOG_LEVEL", "INFO"), component="maintenance")
    logging.getLogger("py4j").setLevel(logging.WARNING)
    p = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    p.add_argument("--op", required=True, choices=OPS)
    p.add_argument("--tables", default=None, help="comma-separated names (see TABLES)")
    p.add_argument("--lake", default=LIVE_LAKE)
    p.add_argument("--token", default="", help="the holder of both leases (live lake)")
    p.add_argument("--retain-hours", type=int, default=MIN_RETAIN_HOURS)
    p.add_argument("--allowed", default=None, help="vacuum: the wrapper's checked list")
    a = p.parse_args(argv)
    allowed: dict[str, set[str]] = {}
    valid_until = 0.0
    try:
        names = parse_tables(a.op, a.tables)
        retain = check_retain(a.retain_hours)
        check_leases(a.lake, a.token, any_lake=a.op == "log-protect")
        check_protected(a.op, names, a.lake)
        if a.op == "vacuum":
            allowed, valid_until = load_allowed(a.allowed, a.token, names)
    except Refused as exc:
        log.error("maintenance refused", extra={"fields": {"op": a.op, "error": str(exc)}})
        return EXIT_REFUSED
    from streaming.gold import heap_peak_bytes
    from streaming.spark_session import allow_recorded_cut_reads, build_spark

    spark = build_spark("valkyrie-maintenance", os.environ.get("SPARK_MASTER", "local[2]"),
                        os.environ.get("SPARK_DRIVER_MEMORY", "1g"), shuffle_partitions=4,
                        extra={LISTING_PARALLELISM: "2"})
    spark.sparkContext.setLogLevel("WARN")
    allow_recorded_cut_reads(spark)          # optimize and check-versions read by version
    t0, code, failures = time.monotonic(), EXIT_OK, []
    listed: dict[str, list[str]] = {}
    try:
        if a.op == "vacuum":
            listed = dry_run_before_vacuum(spark, names, a.lake, retain, allowed, valid_until)
        for name in names:
            if a.op == "vacuum" and time.time() > valid_until:
                raise RuntimeError(f"stopped before {name}: the checked list's valid_until "
                                   "passed")
            rec = run_table(spark, a.op, name, f"{a.lake}/{TABLES[name]}", retain)
            if a.op == "vacuum":
                rec["dry_run_before"] = listed[name]
            why = table_failed(a.op, rec)
            if why:
                failures.append(why)
            log.info("maintenance table", extra={"fields": {"op": a.op, **rec,
                                                            "failed": why}})
    except Refused as exc:                    # the dry runs before the VACUUM: nothing deleted
        log.error("maintenance refused", extra={"fields": {"op": a.op, "error": str(exc)}})
        spark.stop()
        return EXIT_REFUSED
    except Exception as exc:  # noqa: BLE001 (report, exit 1)
        failures.append(f"{type(exc).__name__}: {str(exc).strip().splitlines()[0][:400]}"
                        if str(exc).strip() else type(exc).__name__)
    if failures:
        code = EXIT_FAILED
    log.info("maintenance done", extra={"fields": {
        "op": a.op, "tables": names, "lake": a.lake, "retain_hours": retain,
        "status": "failed" if failures else "ok", "failures": failures,
        "duration_ms": int((time.monotonic() - t0) * 1000),
        "jvm_heap_peak_bytes": heap_peak_bytes(spark)}})
    spark.stop()
    return code


if __name__ == "__main__":
    sys.exit(main())
