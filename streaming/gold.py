"""Gold: a full recompute of the gold tables from S ∪ L at the newest cut (D3.9).

Phase 3 slice 4 plan, sections 2-4. A batch job in the `spark-gold` container (`./data`
read-only, `./data/lake/gold` read-write), started by the laptop wrapper
`e2e/gold_run.py` (`make gold`), which holds `gold.lease`. Steps:

    1. checks: gold.lease names this token; every existing gold table has Delta's log
       cleanup off in its JSON log (D4.1); writer.lease is absent; no replay has a
       `started` row without a `completed` row (Q1 A: refuse while a replay is
       incomplete; its partial writes are beyond every recorded cut anyway);
    2. the runs table: resume an incomplete run at ITS recorded cut, or compare the newest
       recorded cut with the last completed run's: equal -> "up to date" (no write);
       larger -> run n + 1; smaller -> refused ("cut went backwards");
       The newest cut: every Phase 3 control row's cut and every completed replay's
       after cut, sorted; neighbours must be <= in all four components, else refused
       ("cuts not ordered: a second writer?"), before anything is written;
    3. S at cut.silver ∪ L at cut.late (time travel); refused if an event id is in both
       (before any write);
    4. `started` row (insert-if-absent on run_id + phase);
    5. overwrite match_results, coalesce(1), txnAppId "gold", txnVersion n;
    6. overwrite champion_patch_stats, the same way (a resumed run skips a table that
       already holds txn n: D3.2 P4, pinned again as test_slice4_pins G1);
    7. the version of each table that holds txn n, from the Delta log (stdlib);
    8. `completed` row with the cut, table versions and counts.

Spec of both tables (plan section 2, D3.9): match_results one row per match_id, X1-X4,
complete = none of X1, X3, X4; champion_patch_stats per (champion_id, the pick's own
patch), from picks of complete matches, the unit is the (match_id, team) side. Every row
of S ∪ L counts (soft flags, late rows and replayed rows alike); each field is read only
from the event type that owns it. Verify recomputes all of it on its own (R13,
streaming/oracle_gold.py); this module must not import that one.

Exit codes: 0 ran, resumed or up to date; 1 unexpected failure; 2 refused.

Run (inside spark-gold):
    python -m streaming.gold --token <wrapper token>
"""

from __future__ import annotations

import argparse
import logging
import os
import sys
import time
from collections.abc import Callable, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING, Any

from common import delta_log
from common.logging_setup import setup_logging
from streaming import faults, lease
from streaming import log_protection as lp
from streaming.config import GoldJobConfig, delta_snapshot_partitions_from_env

if TYPE_CHECKING:
    from pyspark.sql import DataFrame, SparkSession

log = logging.getLogger("streaming.gold")

EXIT_OK, EXIT_FAILED, EXIT_REFUSED = 0, 1, 2
APP_ID = "gold"
PHASE_STARTED, PHASE_COMPLETED = "started", "completed"
STEPS = ("started", "match_results", "champion_patch_stats", "completed")
CUT_KEYS = ("silver", "late", "dlq", "resolutions")
X_IDS = ("X1", "X2", "X3", "X4")
RUNS_VIEW = "valkyrie_gold_runs_row"
INPUT_COLUMNS = ("event_id", "event_type", "event_time", "match_id", "match_seq",
                 "patch_version", "region", "champion_id", "team", "winning_team",
                 "duration_s", "quality_flags", "origin")
COUNT_FIELDS = ("input_silver_rows", "input_late_rows", "rows_without_match",
                "picks_without_patch", "picks_without_champion", "matches_total",
                "matches_complete", "match_results_rows", "champion_patch_stats_rows")


class GoldRefused(Exception):
    """Gold must not run (exit 2)."""


@dataclass(frozen=True)
class Cut:
    source: str
    versions: tuple[int, int, int, int]

    def as_dict(self) -> dict[str, int]:
        return dict(zip(CUT_KEYS, self.versions, strict=True))


def runs_schema() -> Any:
    from pyspark.sql.types import (
        LongType,
        MapType,
        StringType,
        StructField,
        StructType,
        TimestampType,
    )

    return StructType([
        StructField("run_id", LongType(), True),
        StructField("phase", StringType(), True),            # started | completed
        StructField("cut_source", StringType(), True),
        *[StructField(f"{k}_version", LongType(), True) for k in CUT_KEYS],
        StructField("match_results_version", LongType(), True),
        StructField("champion_patch_stats_version", LongType(), True),
        *[StructField(c, LongType(), True) for c in COUNT_FIELDS],
        StructField("x_counts", MapType(StringType(), LongType()), True),
        StructField("recorded_at", TimestampType(), True),
    ])


# --- step 1-2: checks and the cut ----------------------------------------------------------

def _is_delta(spark: SparkSession, path: str) -> bool:
    from delta.tables import DeltaTable

    return Path(path).exists() and DeltaTable.isDeltaTable(spark, path)


def check_no_incomplete_replay(spark: SparkSession, cfg: GoldJobConfig) -> None:
    """Q1 A: refuse while the writer lease is held or a replay is incomplete."""
    from pyspark.sql import functions as F

    held = lease.read(cfg.silver.lease_path)
    if held is not None:
        raise GoldRefused(f"writer lease held by {held.holder} ({cfg.silver.lease_path}): a "
                          "replay (or another writer) is running or crashed; finish it "
                          "(re-run the same replay id), then make gold")
    if not _is_delta(spark, cfg.silver.replays_path):
        return
    phases = (spark.read.format("delta").load(cfg.silver.replays_path)
              .groupBy("replay_id").agg(F.collect_set("phase").alias("p")).collect())
    stuck = sorted(r["replay_id"] for r in phases if PHASE_COMPLETED not in r["p"])
    if stuck:
        raise GoldRefused(f"replay {stuck[0]} incomplete (started, not completed): re-run it "
                          f"(make replay REPLAY_ID={stuck[0]} ...), then make gold")


def recorded_cuts(spark: SparkSession, cfg: GoldJobConfig) -> list[Cut]:
    """Every Phase 3 control row's cut and every completed replay's after cut."""
    from pyspark.sql import functions as F

    cols = [f"{k}_version" for k in CUT_KEYS]
    out: list[Cut] = []
    if _is_delta(spark, cfg.silver.control_path):
        ctl = spark.read.format("delta").load(cfg.silver.control_path)
        if all(c in ctl.columns for c in ("rules_version", *cols)):
            for r in (ctl.where(F.col("rules_version").isNotNull())
                      .select("silver_query_id", "batch_id", *cols).collect()):
                if None not in (r[c] for c in cols):
                    out.append(Cut(f"control {r['silver_query_id']}/{r['batch_id']}",
                                   tuple(int(r[c]) for c in cols)))  # type: ignore[arg-type]
    if _is_delta(spark, cfg.silver.replays_path):
        for r in (spark.read.format("delta").load(cfg.silver.replays_path)
                  .where(F.col("phase") == PHASE_COMPLETED)
                  .select("replay_id", *cols).collect()):
            if None not in (r[c] for c in cols):
                out.append(Cut(f"replay {r['replay_id']}",
                               tuple(int(r[c]) for c in cols)))  # type: ignore[arg-type]
    return out


def newest_cut(cuts: Sequence[Cut]) -> Cut:
    """The largest cut; refuses unless all cuts form a chain (componentwise <=). A tie
    takes a control row."""
    if not cuts:
        raise GoldRefused("no recorded cut: no Phase 3 control row and no completed replay")
    chain = sorted(cuts, key=lambda c: (c.versions, not c.source.startswith("control")))
    for a, b in zip(chain, chain[1:], strict=False):
        if any(x > y for x, y in zip(a.versions, b.versions, strict=True)):
            raise GoldRefused(f"cuts not ordered: a second writer? {a.source} {a.as_dict()} "
                              f"vs {b.source} {b.as_dict()}")
    top = chain[-1].versions
    return next(c for c in chain if c.versions == top)


def _runs(spark: SparkSession, cfg: GoldJobConfig) -> dict[int, dict[str, dict[str, Any]]]:
    if not _is_delta(spark, cfg.runs_path):
        return {}
    out: dict[int, dict[str, dict[str, Any]]] = {}
    for r in spark.read.format("delta").load(cfg.runs_path).collect():
        phases = out.setdefault(int(r["run_id"]), {})
        if r["phase"] in phases:
            raise GoldRefused(f"gold run {r['run_id']} has two {r['phase']} rows")
        phases[r["phase"]] = r.asDict()
    return out


def _cut_of(row: dict[str, Any]) -> tuple[int, int, int, int]:
    return tuple(int(row[f"{k}_version"]) for k in CUT_KEYS)  # type: ignore[return-value]


@dataclass(frozen=True)
class Decision:
    action: str                   # run | resume | up_to_date
    run_id: int
    cut: Cut


def decide(runs: dict[int, dict[str, dict[str, Any]]], newest: Cut | None) -> Decision:
    """Step 2: resume an incomplete run, or compare the newest cut with the last
    completed run's (plan 3.3)."""
    if runs:
        last = max(runs)
        ph = runs[last]
        if PHASE_COMPLETED not in ph:
            st = ph[PHASE_STARTED]
            return Decision("resume", last, Cut(st["cut_source"], _cut_of(st)))
        done_cut = _cut_of(ph[PHASE_COMPLETED])
        if newest is None:
            raise GoldRefused("no recorded cut")
        if newest.versions == done_cut:
            return Decision("up_to_date", last, Cut(ph[PHASE_COMPLETED]["cut_source"],
                                                    done_cut))
        if any(a < b for a, b in zip(newest.versions, done_cut, strict=True)):
            raise GoldRefused(f"cut went backwards: newest {newest.as_dict()} is below run "
                              f"{last}'s {dict(zip(CUT_KEYS, done_cut, strict=True))}")
        return Decision("run", last + 1, newest)
    if newest is None:
        raise GoldRefused("no recorded cut")
    return Decision("run", 1, newest)


# --- step 4: the input and both tables -----------------------------------------------------

def read_input(spark: SparkSession, cfg: GoldJobConfig, cut: Cut) -> DataFrame:
    """S at cut.silver ∪ L at cut.late, with `source`; refused if they overlap."""
    from pyspark.sql import functions as F

    def at(path: str, v: int, source: str) -> DataFrame:
        df = spark.read.format("delta").option("versionAsOf", v).load(path)
        missing = [c for c in INPUT_COLUMNS if c not in df.columns]
        if missing:
            raise GoldRefused(f"{path} at version {v} lacks {missing}: start the streaming "
                              "job once so its start-up upgrade adds them")
        return df.select(*INPUT_COLUMNS).withColumn("source", F.lit(source))

    s, late, _, _ = cut.versions
    u = at(cfg.silver.table_path, s, "silver").unionByName(
        at(cfg.silver.late_path, late, "late")).persist()
    st = u.agg(F.count(F.lit(1)).alias("n"), F.count_distinct("event_id").alias("ids"),
               F.count("event_id").alias("keyed")).first()
    if int(st["n"]) != int(st["ids"]) or int(st["keyed"]) != int(st["n"]):
        u.unpersist()
        raise GoldRefused(f"S and L overlap at the cut (or a NULL event id): {st['n']} rows, "
                          f"{st['ids']} distinct ids (R9); gold would count an event twice")
    return u


def _sum(cond: Any) -> Any:
    from pyspark.sql import functions as F

    return F.sum(F.when(cond, 1).otherwise(0)).cast("long")


def match_results(rows: DataFrame) -> DataFrame:
    """One row per match_id (rows with a NULL match_id are left out, counted elsewhere)."""
    from pyspark.sql import functions as F

    t = F.col("event_type")
    is_end, is_start, is_pick = t == "match_end", t == "match_start", t == "champion_pick"
    agg = (rows.where(F.col("match_id").isNotNull()).groupBy("match_id").agg(
        F.collect_set("patch_version").alias("_patches"),
        F.collect_set("region").alias("_regions"),
        F.min(F.when(is_start, F.col("event_time"))).alias("start_time"),
        F.min(F.when(is_end, F.col("event_time"))).alias("end_time"),
        _sum(is_start).alias("_n_start"), _sum(is_end).alias("_n_end"),
        F.max(F.when(is_end, F.col("duration_s"))).alias("_duration"),
        F.max(F.when(is_end, F.col("winning_team"))).alias("_winner"),
        _sum(is_pick & (F.col("team") == "blue")).alias("blue_picks"),
        _sum(is_pick & (F.col("team") == "red")).alias("red_picks"),
        F.count(F.lit(1)).cast("long").alias("n_events"),
        _sum(F.col("source") == "late").alias("n_late"),
        _sum(F.coalesce(F.col("origin") == "replay", F.lit(False))).alias("n_replayed"),
        _sum(F.coalesce(F.size("quality_flags") > 0, F.lit(False))).alias("n_flagged"),
        F.array_sort(F.array_distinct(F.flatten(F.collect_list(
            F.coalesce(F.col("quality_flags"), F.array().cast("array<string>"))))))
        .alias("flags"),
        F.count("match_seq").alias("_seq_known"),
        F.count_distinct("match_seq").alias("_seq_distinct"),
        F.min("match_seq").alias("_seq_min"), F.max("match_seq").alias("_seq_max")))
    one_end = F.col("_n_end") == 1
    x1 = (F.col("_n_start") == 0) | (F.col("_n_end") == 0)
    x2 = ((F.col("_seq_known") != F.col("n_events"))
          | (F.col("_seq_distinct") != F.col("_seq_known"))
          | ~F.coalesce((F.col("_seq_min") == 1) & (F.col("_seq_max") == F.col("_seq_known")),
                        F.lit(False)))
    x3 = (F.col("blue_picks") != F.col("red_picks")) | (F.col("blue_picks") == 0)
    x4 = F.col("_n_end") > 1
    xs = F.filter(F.array(*[F.when(c, F.lit(x)) for c, x in
                            zip((x1, x2, x3, x4), X_IDS, strict=True)]),
                  lambda v: v.isNotNull())
    return agg.select(
        "match_id",
        F.when(F.size("_patches") == 1, F.element_at("_patches", 1)).alias("patch_version"),
        F.size("_patches").cast("long").alias("n_patches"),
        F.when(F.size("_regions") == 1, F.element_at("_regions", 1)).alias("region"),
        "start_time", "end_time",
        F.when(one_end, F.col("_duration")).cast("int").alias("duration_s"),
        F.when(one_end, F.col("_winner")).alias("winning_team"),
        "blue_picks", "red_picks", "n_events", "n_late", "n_replayed", "n_flagged", "flags",
        xs.alias("x_checks"),
        (~(x1 | x3 | x4)).alias("complete"))


def champion_patch_stats(rows: DataFrame, matches: DataFrame) -> tuple[DataFrame, DataFrame]:
    """(stats, pick counts) from the picks of complete matches; the unit is the
    (match_id, team) side (D3.9). Picks without a champion or patch are left out and
    counted."""
    from pyspark.sql import functions as F

    picks = (rows.where((F.col("event_type") == "champion_pick")
                        & F.col("team").isin("blue", "red"))
             .select("match_id", "team", "champion_id", "patch_version")
             .join(matches.where(F.col("complete"))
                   .select("match_id", "winning_team", "n_flagged"), "match_id"))
    left_out = picks.agg(
        _sum(F.col("champion_id").isNull()).alias("picks_without_champion"),
        _sum(F.col("champion_id").isNotNull() & F.col("patch_version").isNull())
        .alias("picks_without_patch"))
    sides = (picks.where(F.col("champion_id").isNotNull() & F.col("patch_version").isNotNull())
             .select("champion_id", "patch_version", "match_id", "team",
                     F.coalesce(F.col("team") == F.col("winning_team"), F.lit(False))
                     .alias("won"), (F.col("n_flagged") > 0).alias("flagged"))
             .dropDuplicates(["champion_id", "patch_version", "match_id", "team"]))
    stats = (sides.groupBy("champion_id", "patch_version").agg(
        F.count(F.lit(1)).cast("long").alias("games"), _sum(F.col("won")).alias("wins"),
        _sum(F.col("flagged")).alias("games_with_flags"))
        .select("champion_id", "patch_version", "games", "wins",
                (F.col("wins") / F.col("games")).cast("double").alias("win_rate"),
                "games_with_flags"))
    return stats, left_out


@dataclass
class Computed:
    matches: DataFrame
    stats: DataFrame
    counts: dict[str, Any]

    def release(self) -> None:
        self.matches.unpersist()
        self.stats.unpersist()


def compute(rows: DataFrame) -> Computed:
    """Both tables (persisted) and the run counts."""
    from pyspark.sql import functions as F

    matches = match_results(rows).persist()
    stats, left_out = champion_patch_stats(rows, matches)
    stats = stats.persist()
    inp = rows.agg(_sum(F.col("source") == "silver").alias("input_silver_rows"),
                   _sum(F.col("source") == "late").alias("input_late_rows"),
                   _sum(F.col("match_id").isNull()).alias("rows_without_match")).first()
    m = matches.agg(F.count(F.lit(1)).alias("n"), _sum(F.col("complete")).alias("c"),
                    *[_sum(F.array_contains("x_checks", x)).alias(x) for x in X_IDS]).first()
    lo = left_out.first()
    n_stats = stats.count()
    counts: dict[str, Any] = {
        "input_silver_rows": int(inp["input_silver_rows"] or 0),
        "input_late_rows": int(inp["input_late_rows"] or 0),
        "rows_without_match": int(inp["rows_without_match"] or 0),
        "picks_without_patch": int(lo["picks_without_patch"] or 0),
        "picks_without_champion": int(lo["picks_without_champion"] or 0),
        "matches_total": int(m["n"]), "matches_complete": int(m["c"] or 0),
        "match_results_rows": int(m["n"]), "champion_patch_stats_rows": n_stats,
        "x_counts": {x: int(m[x] or 0) for x in X_IDS}}
    return Computed(matches, stats, counts)


# --- steps 3, 5-8: writes ------------------------------------------------------------------

def _ensure_runs_table(spark: SparkSession, cfg: GoldJobConfig) -> None:
    from delta.tables import DeltaTable

    if not _is_delta(spark, cfg.runs_path):
        (DeltaTable.createIfNotExists(spark).location(cfg.runs_path).addColumns(runs_schema())
         .property("delta.appendOnly", "true").execute())
        log.info("gold runs table created", extra={"fields": {"table_path": cfg.runs_path}})


def _runs_row(spark: SparkSession, cfg: GoldJobConfig, row: dict[str, Any]) -> int:
    schema = runs_schema()
    values = {f.name: row.get(f.name) for f in schema.fields}
    df = spark.createDataFrame([tuple(values.values())], schema)
    df.createOrReplaceTempView(RUNS_VIEW)
    cols = ", ".join(f"`{c}`" for c in values)
    vals = ", ".join(f"s.`{c}`" for c in values)
    r = spark.sql(f"MERGE INTO delta.`{cfg.runs_path}` t USING {RUNS_VIEW} s "
                  "ON t.run_id = s.run_id AND t.phase = s.phase "
                  f"WHEN NOT MATCHED THEN INSERT ({cols}) VALUES ({vals})").first()
    return int(r["num_inserted_rows"]) if r is not None else 0


def log_protected_tables(cfg: GoldJobConfig) -> dict[str, str]:
    """The tables gold writes, by log-check's names (D4.1). A result table that does not
    exist yet is created by `_overwrite` with the session default's property (pin L4)."""
    return {"gold_runs": cfg.runs_path, "match_results": cfg.match_results_path,
            "champion_patch_stats": cfg.champion_patch_stats_path}


def _overwrite(df: DataFrame, path: str, run_id: int) -> None:
    (df.coalesce(1).write.format("delta").mode("overwrite")
     .option("txnAppId", APP_ID).option("txnVersion", run_id).save(path))


def version_of_txn(path: str, run_id: int) -> int:
    """The table version whose commit holds txn (gold, run_id) (pinned: G1)."""
    found = [t["delta_version"] for t in delta_log.txn_actions(delta_log.read_commits(
        Path(path))) if t["appId"] == APP_ID and int(t["version"]) == run_id]
    if len(found) != 1:
        raise RuntimeError(f"{path}: {len(found)} commits hold txn ({APP_ID}, {run_id})")
    return int(found[0])


def run_gold(spark: SparkSession, cfg: GoldJobConfig, token: str | None, *,
             now: datetime | None = None, force: bool = False,
             after_step: Callable[[str], None] | None = None) -> dict[str, Any]:
    """Steps 1-8 (module docstring). Returns a summary; raises GoldRefused (exit 2).

    `token`: the gold lease must hold it (None skips the lease check: library calls in
    tests). `force`: a new run even when up to date (tests only: same cut twice gives
    identical rows). `after_step(name)`: tests raise from it to crash after a step."""
    from streaming.spark_session import allow_recorded_cut_reads

    allow_recorded_cut_reads(spark)          # resumes read the run's recorded cut (D2 B)
    hook = after_step or (lambda _step: None)
    if token is not None:
        held = lease.read(cfg.gold_lease_path)
        if held is None:
            raise GoldRefused(f"gold lease {cfg.gold_lease_path} is not held; run gold "
                              "through `make gold` (the wrapper takes the lease)")
        if held.holder != token:
            raise GoldRefused(f"gold lease {cfg.gold_lease_path} is held by "
                              f"{held.describe()}, not by {token}")
    if problems := lp.unprotected(log_protected_tables(cfg)):
        raise GoldRefused(lp.refusal("gold", problems))
    check_no_incomplete_replay(spark, cfg)
    runs = _runs(spark, cfg)
    cuts = recorded_cuts(spark, cfg)
    newest = newest_cut(cuts) if cuts or not runs else None
    d = decide(runs, newest)
    if d.action == "up_to_date" and force:
        d = Decision("run", d.run_id + 1, newest or d.cut)
    if d.action == "up_to_date":
        log.info("gold up to date", extra={"fields": {"run_id": d.run_id,
                                                      "cut": d.cut.as_dict()}})
        return {"status": "up_to_date", "run_id": d.run_id, "cut": d.cut.as_dict(),
                "cut_source": d.cut.source}
    if d.action == "resume" and d.cut.versions not in {c.versions for c in cuts}:
        raise GoldRefused(f"run {d.run_id} started at cut {d.cut.as_dict()}, which no "
                          "recorded cut has")

    if isinstance(after_step, faults.StepHook):
        after_step.ident = d.run_id              # recorded in a fault marker (slice 5)
    at = now or datetime.now(UTC)
    base = {"run_id": d.run_id, "cut_source": d.cut.source,
            **{f"{k}_version": v for k, v in d.cut.as_dict().items()}}
    rows = read_input(spark, cfg, d.cut)        # the overlap guard refuses before any write
    try:
        _ensure_runs_table(spark, cfg)
        if d.action == "run":
            _runs_row(spark, cfg, {**base, "phase": PHASE_STARTED, "recorded_at": at})
        hook("started")
        c = compute(rows)
        try:
            _overwrite(c.matches, cfg.match_results_path, d.run_id)
            hook("match_results")
            _overwrite(c.stats, cfg.champion_patch_stats_path, d.run_id)
            hook("champion_patch_stats")
        finally:
            c.release()
    finally:
        rows.unpersist()
    versions = {"match_results_version": version_of_txn(cfg.match_results_path, d.run_id),
                "champion_patch_stats_version": version_of_txn(cfg.champion_patch_stats_path,
                                                               d.run_id)}
    _runs_row(spark, cfg, {**base, **versions, **c.counts, "phase": PHASE_COMPLETED,
                           "recorded_at": now or datetime.now(UTC)})
    hook("completed")
    return {"status": "resumed" if d.action == "resume" else "completed",
            "run_id": d.run_id, "cut": d.cut.as_dict(), "cut_source": d.cut.source,
            **versions, "counts": c.counts}


def heap_peak_bytes(spark: SparkSession, wait_s: float = 20.0) -> int | None:
    """The driver's JVM heap peak from this session's REST endpoint (as replay's)."""
    from streaming.replay import heap_peak_bytes as hp

    return hp(spark, wait_s)


def main(argv: list[str] | None = None) -> int:
    setup_logging(os.environ.get("LOG_LEVEL", "INFO"), component="gold")
    logging.getLogger("py4j").setLevel(logging.WARNING)
    p = argparse.ArgumentParser(description=__doc__.split("\n", 1)[0])
    p.add_argument("--token", required=True, help="the gold lease holder (the wrapper's)")
    a = p.parse_args(argv)
    try:
        faults.configure(process="gold")     # test-only hooks: inert unless set (slice 5)
    except faults.FaultSetupError as exc:
        log.error("gold refused", extra={"fields": {"error": str(exc)}})
        return EXIT_REFUSED
    cfg = GoldJobConfig.from_env()
    from streaming.spark_session import build_spark

    spark = build_spark("valkyrie-gold", os.environ.get("SPARK_MASTER", "local[2]"),
                        os.environ.get("SPARK_DRIVER_MEMORY", "1g"), shuffle_partitions=4,
                        delta_snapshot_partitions=delta_snapshot_partitions_from_env())
    spark.sparkContext.setLogLevel("WARN")
    t0 = time.monotonic()
    code, summary = EXIT_OK, {}
    try:
        summary = run_gold(spark, cfg, a.token, after_step=faults.step_hook("gold"))
    except GoldRefused as exc:
        log.error("gold refused", extra={"fields": {"error": str(exc)}})
        code = EXIT_REFUSED
    except Exception as exc:  # noqa: BLE001 (report, exit 1)
        log.error("gold failed", extra={"fields": {
            "error_type": type(exc).__name__,
            "error": str(exc).strip().splitlines()[0][:500] if str(exc).strip() else ""}})
        code = EXIT_FAILED
    heap = heap_peak_bytes(spark)
    if code == EXIT_OK:
        log.info(f"gold {summary.get('status', '').replace('_', ' ')}", extra={"fields": {
            **summary, "duration_ms": int((time.monotonic() - t0) * 1000),
            "jvm_heap_peak_bytes": heap}})
    else:
        log.info("gold memory", extra={"fields": {"jvm_heap_peak_bytes": heap}})
    spark.stop()
    return code


if __name__ == "__main__":
    sys.exit(main())
