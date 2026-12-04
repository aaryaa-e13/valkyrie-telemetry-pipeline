"""Phase 3 slice 4: streaming/gold.py (slice 4 plan 5.5; DECISIONS D3.9).

Runs inside the Spark image (make test-spark SPARK_TESTS=tests/spark/test_gold.py). Every
table lives in pytest's tmp_path. Expected results are fixed before the code:
* the corpus lake: tests/gold_corpus.py's rows written straight into silver and late,
  one Phase 3 control row recording the cut; gold must give the hand-written tables
  (the same ones verify's stdlib oracle must give, tests/unit/test_oracle_gold.py);
* lakes built by the real stream: addendum B (a batch that crashed after its late
  write is invisible) and the slice 2 fixture run with a replay of its SEA match.
"""

from __future__ import annotations

import json
import shutil
from collections.abc import Iterator
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import DataFrame, SparkSession  # noqa: E402

from common import delta_log as dl  # noqa: E402
from common.manifest_reader import load_manifest  # noqa: E402
from e2e.gold_evidence import judge_gold_delta  # noqa: E402
from streaming import dlq, lease  # noqa: E402
from streaming import gold as gd  # noqa: E402
from streaming import replay as rp  # noqa: E402
from streaming.config import GoldJobConfig, SilverJobConfig  # noqa: E402
from streaming.silver import (  # noqa: E402
    plan_batch,
    process_batch,
    read_d_open,
    write_dlq,
    write_late,
)
from tests import gold_corpus as gc  # noqa: E402
from tests.spark.dlq_helpers import _cfg, frozen  # noqa: E402
from tests.spark.test_dlq_oracle import FIXTURE, MESSAGES, _append, _run_stream, fixture_df  # noqa: E402
from tests.spark.test_dlq_recovery import B2, _setup  # noqa: E402

ROW_SCHEMA = ("event_id string, event_type string, event_time timestamp, match_id string, "
              "match_seq int, patch_version string, region string, player_id string, "
              "champion_id string, team string, victim_id string, item_id string, gold long, "
              "winning_team string, duration_s int, quality_flags array<string>, "
              "origin string")
CONTROL_SCHEMA = ("silver_query_id string, batch_id long, rules_version int, "
                  "silver_version long, late_version long, dlq_version long, "
                  "resolutions_version long")
GOLD_TABLES = ("match_results_path", "champion_patch_stats_path", "runs_path")


def _naive(v: Any) -> Any:
    return v.astimezone(UTC).replace(tzinfo=None) if isinstance(v, datetime) else v


def _rows(spark: SparkSession, path: str, version: int | None = None) -> list[dict[str, Any]]:
    r = spark.read.format("delta")
    if version is not None:
        r = r.option("versionAsOf", version)
    return [{k: _naive(v) for k, v in x.asDict().items()} for x in r.load(path).collect()]


def _sorted(rows: list[dict[str, Any]], key: tuple[str, ...]) -> list[dict[str, Any]]:
    return sorted(({k: _naive(v) for k, v in r.items()} for r in rows),
                  key=lambda r: tuple(str(r[k]) for k in key))


def _write_rows(spark: SparkSession, path: str, rows: list[dict[str, Any]],
                mode: str = "overwrite") -> None:
    cols = [c.split()[0] for c in ROW_SCHEMA.split(", ")]
    spark.createDataFrame([tuple(r[c] for c in cols) for r in rows], ROW_SCHEMA) \
        .coalesce(1).write.format("delta").mode(mode).save(path)


def _control(spark: SparkSession, cfg: SilverJobConfig, rows: list[tuple[Any, ...]],
             mode: str = "append") -> None:
    spark.createDataFrame(rows, CONTROL_SCHEMA).coalesce(1).write.format("delta") \
        .mode(mode).save(cfg.control_path)


def _versions(cfg: GoldJobConfig) -> dict[str, int | None]:
    return {t: dl.current_version(getattr(cfg, t)) for t in GOLD_TABLES}


def _gold(spark: SparkSession, cfg: GoldJobConfig, **kw: Any) -> dict[str, Any]:
    return gd.run_gold(spark, cfg, None, **kw)


def _runs(spark: SparkSession, cfg: GoldJobConfig) -> dict[tuple[int, str], dict[str, Any]]:
    return {(r["run_id"], r["phase"]): r for r in _rows(spark, cfg.runs_path)}


# --- the corpus lake ------------------------------------------------------------------------

@pytest.fixture(scope="module")
def corpus_base(spark: SparkSession, tmp_path_factory: pytest.TempPathFactory) -> Path:
    root = tmp_path_factory.mktemp("gold") / "lake"
    s = _cfg(root)
    _write_rows(spark, s.table_path, [r for r in gc.ROWS if r["source"] == "silver"])
    _write_rows(spark, s.late_path, [r for r in gc.ROWS if r["source"] == "late"])
    _control(spark, s, [("q-0", 0, None, None, None, None, None),       # a legacy row
                        ("q-1", 0, 1, 0, 0, 3, 1)], mode="overwrite")
    return root


@pytest.fixture
def corpus(corpus_base: Path, tmp_path: Path) -> Iterator[GoldJobConfig]:
    shutil.copytree(corpus_base, tmp_path / "lake")
    yield GoldJobConfig(_cfg(tmp_path / "lake"))


def test_the_corpus_gives_the_hand_written_tables_and_counts(
        spark: SparkSession, corpus: GoldJobConfig) -> None:
    out = _gold(spark, corpus)
    assert (out["status"], out["run_id"], out["cut_source"]) == ("completed", 1, "control q-1/0")
    assert out["cut"] == {"silver": 0, "late": 0, "dlq": 3, "resolutions": 1}
    got = _sorted(_rows(spark, corpus.match_results_path), ("match_id",))
    assert got == _sorted(gc.EXPECTED_MATCHES, ("match_id",))
    got_s = _sorted(_rows(spark, corpus.champion_patch_stats_path),
                    ("champion_id", "patch_version"))
    assert got_s == _sorted(gc.EXPECTED_STATS, ("champion_id", "patch_version"))
    assert out["counts"] == gc.EXPECTED_COUNTS
    done = _runs(spark, corpus)[(1, "completed")]
    assert {k: done[k] for k in gc.EXPECTED_COUNTS if k != "x_counts"} == {
        k: v for k, v in gc.EXPECTED_COUNTS.items() if k != "x_counts"}
    assert done["x_counts"] == gc.EXPECTED_COUNTS["x_counts"]
    assert (done["match_results_version"], done["champion_patch_stats_version"]) == (0, 0)


def test_the_tables_have_one_file_each(spark: SparkSession, corpus: GoldJobConfig) -> None:
    _gold(spark, corpus)
    for path in (corpus.match_results_path, corpus.champion_patch_stats_path):
        assert len(dl.live_adds(dl.read_commits(Path(path)))) == 1


# --- same cut twice -------------------------------------------------------------------------

def test_the_same_cut_again_is_up_to_date_and_writes_nothing(
        spark: SparkSession, corpus: GoldJobConfig) -> None:
    _gold(spark, corpus)
    before = _versions(corpus)
    out = _gold(spark, corpus)
    assert (out["status"], out["run_id"]) == ("up_to_date", 1)
    assert _versions(corpus) == before


def _except_all_both_ways(a: DataFrame, b: DataFrame) -> tuple[int, int]:
    return a.exceptAll(b).count(), b.exceptAll(a).count()


def test_a_second_computation_at_the_same_cut_gives_identical_rows(
        spark: SparkSession, corpus: GoldJobConfig) -> None:
    _gold(spark, corpus)
    out = _gold(spark, corpus, force=True)
    assert (out["status"], out["run_id"]) == ("completed", 2)
    runs = _runs(spark, corpus)
    for path, col in ((corpus.match_results_path, "match_results_version"),
                      (corpus.champion_patch_stats_path, "champion_patch_stats_version")):
        v1, v2 = runs[(1, "completed")][col], runs[(2, "completed")][col]
        assert v2 == v1 + 1
        a = spark.read.format("delta").option("versionAsOf", v1).load(path)
        b = spark.read.format("delta").option("versionAsOf", v2).load(path)
        assert a.schema == b.schema
        assert _except_all_both_ways(a, b) == (0, 0)


# --- crash after each step, then the next run resumes ---------------------------------------

class Crash(Exception):
    pass


@pytest.mark.parametrize("step", ["started", "match_results", "champion_patch_stats",
                                  "completed"])
def test_a_crash_after_each_step_then_the_next_run_equals_a_crash_free_run(
        spark: SparkSession, corpus_base: Path, tmp_path: Path, step: str) -> None:
    ref = GoldJobConfig(_cfg(tmp_path / "ref"))
    shutil.copytree(corpus_base, tmp_path / "ref")
    _gold(spark, ref)
    cfg = GoldJobConfig(_cfg(tmp_path / "crash"))
    shutil.copytree(corpus_base, tmp_path / "crash")

    def boom(name: str) -> None:
        if name == step:
            raise Crash(name)

    with pytest.raises(Crash):
        _gold(spark, cfg, after_step=boom)
    mid = _versions(cfg)
    out = _gold(spark, cfg)
    assert out["status"] == ("up_to_date" if step == "completed" else "resumed")
    assert out["run_id"] == 1
    if step == "match_results":                       # P4: the first table is skipped
        assert _versions(cfg)["match_results_path"] == mid["match_results_path"] == 0
    for path in ("match_results_path", "champion_patch_stats_path"):
        assert _sorted(_rows(spark, getattr(cfg, path)), ("match_id",) if "match" in path
                       else ("champion_id", "patch_version")) == _sorted(
            _rows(spark, getattr(ref, path)), ("match_id",) if "match" in path
            else ("champion_id", "patch_version"))
    a, b = _runs(spark, cfg), _runs(spark, ref)
    assert set(a) == set(b) == {(1, "started"), (1, "completed")}
    drop = {"recorded_at"}
    assert {k: v for k, v in a[(1, "completed")].items() if k not in drop} == \
        {k: v for k, v in b[(1, "completed")].items() if k not in drop}


# --- refusals --------------------------------------------------------------------------------

def test_the_gold_lease_must_hold_the_token(spark: SparkSession,
                                            corpus: GoldJobConfig) -> None:
    with pytest.raises(gd.GoldRefused, match="not held"):
        gd.run_gold(spark, corpus, "tok-1")
    lease.acquire(corpus.gold_lease_path, "tok-2")
    with pytest.raises(gd.GoldRefused, match="held by tok-2"):
        gd.run_gold(spark, corpus, "tok-1")
    assert gd.run_gold(spark, corpus, "tok-2")["status"] == "completed"


def test_a_held_writer_lease_is_refused(spark: SparkSession, corpus: GoldJobConfig) -> None:
    lease.acquire(corpus.silver.lease_path, "rp-9")
    with pytest.raises(gd.GoldRefused, match="writer lease held by rp-9"):
        _gold(spark, corpus)
    assert dl.current_version(corpus.runs_path) is None


def _replays_row(spark: SparkSession, cfg: SilverJobConfig, rid: str, phase: str,
                 cut: tuple[int, int, int, int]) -> None:
    spark.createDataFrame([(rid, phase, 2, "{}", {}, 0, *cut, datetime.now(UTC))],
                          dlq.REPLAYS_SCHEMA).write.format("delta").mode("append") \
        .save(cfg.replays_path)


def test_an_incomplete_replay_is_refused_then_its_cut_is_used(
        spark: SparkSession, corpus: GoldJobConfig) -> None:
    _replays_row(spark, corpus.silver, "rp-1", "started", (0, 0, 3, 1))
    with pytest.raises(gd.GoldRefused, match="replay rp-1 incomplete"):
        _gold(spark, corpus)
    assert dl.current_version(corpus.runs_path) is None
    _replays_row(spark, corpus.silver, "rp-1", "completed", (0, 0, 3, 2))
    out = _gold(spark, corpus)
    assert (out["cut_source"], out["cut"]["resolutions"]) == ("replay rp-1", 2)


def test_unordered_cuts_are_refused_before_any_write(spark: SparkSession,
                                                     corpus: GoldJobConfig) -> None:
    _replays_row(spark, corpus.silver, "rp-1", "started", (0, 0, 2, 1))
    _replays_row(spark, corpus.silver, "rp-1", "completed", (0, 0, 2, 2))  # dlq 2 < 3, res 2 > 1
    with pytest.raises(gd.GoldRefused, match="cuts not ordered: a second writer"):
        _gold(spark, corpus)
    assert dl.current_version(corpus.runs_path) is None
    assert dl.current_version(corpus.match_results_path) is None


def test_no_phase3_control_row_is_refused(spark: SparkSession, corpus: GoldJobConfig) -> None:
    _control(spark, corpus.silver, [("q-0", 0, None, None, None, None, None)],
             mode="overwrite")
    with pytest.raises(gd.GoldRefused, match="no recorded cut"):
        _gold(spark, corpus)


def test_silver_and_late_overlapping_at_the_cut_is_refused(
        spark: SparkSession, corpus: GoldJobConfig) -> None:
    dup = dict(gc.ROWS[0], source="late")                      # m01-1 is in silver
    _write_rows(spark, corpus.silver.late_path, [dup], mode="append")
    _control(spark, corpus.silver, [("q-1", 1, 1, 0, 1, 3, 1)])
    with pytest.raises(gd.GoldRefused, match="S and L overlap at the cut"):
        _gold(spark, corpus)
    assert dl.current_version(corpus.match_results_path) is None
    assert dl.current_version(corpus.runs_path) is None        # refused before `started`


# --- addendum B: a batch that crashed after its late write is invisible ----------------------

def test_a_batch_crashed_after_its_late_write_is_not_in_gold(
        spark: SparkSession, tmp_path: Path, tail_offsets: Any) -> None:
    fz = tmp_path / "frozen"
    s = _setup(spark, tmp_path / "lake", fz, tail_offsets)          # batches 0, 1 done
    cfg = GoldJobConfig(s)
    late_before = spark.read.format("delta").load(s.late_path).count()
    plan = plan_batch(frozen(spark, B2, fz / "b2"), 2, s, "q-1", datetime.now(UTC))
    write_dlq(spark, s, plan)
    d_open, _ = read_d_open(spark, s, plan)
    write_late(spark, s, plan, d_open)                               # crash here
    plan.release()
    d_open.unpersist()
    assert spark.read.format("delta").load(s.late_path).count() == late_before + 1
    out = _gold(spark, cfg)
    assert out["cut_source"] == "control q-1/1"
    assert out["counts"]["input_late_rows"] == late_before            # l1 is not in gold
    process_batch(frozen(spark, B2, fz / "b2"), 2, s, "q-1")         # the re-run
    out2 = _gold(spark, cfg)
    assert (out2["run_id"], out2["cut_source"]) == (2, "control q-1/2")
    n_s = spark.read.format("delta").load(s.table_path).count()
    n_l = spark.read.format("delta").load(s.late_path).count()
    assert (out2["counts"]["input_silver_rows"], out2["counts"]["input_late_rows"]) == (
        n_s, n_l)


# --- the real bad-data run: gold before and after the replay of its SEA match ---------------

def test_after_the_replay_gold_gains_exactly_the_sea_match(
        spark: SparkSession, tmp_path: Path) -> None:
    s = _cfg(tmp_path / "lake")
    cfg = GoldJobConfig(s)
    _append(spark, s, fixture_df(spark, MESSAGES))
    _run_stream(spark, s)
    path = tmp_path / "run.json"
    path.write_text(json.dumps(FIXTURE["manifest"]), encoding="utf-8")
    bd = load_manifest(path).bad_data
    assert bd is not None and bd.new_region_match
    g1 = _gold(spark, cfg)
    m1 = _rows(spark, cfg.match_results_path)
    s1 = _rows(spark, cfg.champion_patch_stats_path)
    lease.acquire(s.lease_path, "rp-1")
    try:
        rp.run_replay(spark, s, rp.ReplayRequest("rp-1", 2, ("bad_enum",)))
    finally:
        lease.release(s.lease_path, "rp-1")
    g2 = _gold(spark, cfg)
    assert (g1["run_id"], g2["run_id"], g2["cut_source"]) == (1, 2, "replay rp-1")
    m2 = _rows(spark, cfg.match_results_path)
    s2 = _rows(spark, cfg.champion_patch_stats_path)
    sea_rows = [r for p in (s.table_path, s.late_path) for r in _rows(spark, p)
                if r["match_id"] == bd.new_region_match]
    sides = {(r["champion_id"], r["patch_version"], r["team"]) for r in sea_rows
             if r["event_type"] == "champion_pick"}
    assert len(sides) >= 2
    problems, ev = judge_gold_delta(m1, m2, s1, s2, bd.new_region_match, sides)
    assert problems == [], (problems, ev)
    sea = next(m for m in m2 if m["match_id"] == bd.new_region_match)
    assert (sea["region"], sea["n_replayed"], sea["complete"]) == ("SEA", sea["n_events"],
                                                                   True)
    assert _gold(spark, cfg)["status"] == "up_to_date"
