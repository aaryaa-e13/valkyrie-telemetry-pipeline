"""Slice 6a, D3.11 D1 A / D2 B: every process that reads a RECORDED cut (verify, gold,
replay) turns Delta's 7-day time-travel refusal (pin V6) off in its own session, with
spark.sql.files.ignoreMissingFiles false. The streaming job does not (pin V7).

Shape of every test: the lake's Delta logs are aged 8 days (as after an idle week), then
fresh data arrives, so each recorded cut is a non-newest version older than 7 days. Each
test starts from Delta's default (the setting ON) and first shows that a plain read of the
old cut is refused there, so the test proves the setting is what makes it pass.
"""

from __future__ import annotations

import shutil
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402

from common import delta_log as dl  # noqa: E402
from streaming import gold as gd  # noqa: E402
from streaming import lease  # noqa: E402
from streaming import oracle_replay as orp  # noqa: E402
from streaming import replay as rp  # noqa: E402
from streaming.config import GoldJobConfig, SilverJobConfig  # noqa: E402
from streaming.spark_session import TIME_TRAVEL_RETENTION_CHECK as TT_KEY  # noqa: E402
from streaming.verify_manifest import verify_silver  # noqa: E402
from tests.spark import test_slice6_pins as pins  # noqa: E402
from tests.spark.dlq_helpers import _cfg  # noqa: E402
from tests.spark.test_dlq_oracle import _append, fixture_df  # noqa: E402
from tests.spark.test_slice6_pins import (  # noqa: E402
    PARTS,
    _age_lake_logs,
    _outcome,
    _r12,
    _r13,
    _stream,
)

base = pins.base            # the pin file's module-scoped lake: 2 parts, rp-1, gold runs 1-2


@pytest.fixture
def cut_lake(base: Path, tmp_path: Path) -> GoldJobConfig:
    shutil.copytree(base, tmp_path / "lake")
    shutil.copy(base.parent / "run.json", tmp_path / "run.json")
    return GoldJobConfig(_cfg(tmp_path / "lake"))


class Crash(Exception):
    pass


def _default_on(spark: SparkSession) -> None:
    spark.conf.unset(TT_KEY)
    assert spark.conf.get(TT_KEY) == "true"


def _refused_plainly(spark: SparkSession, table: str, version: int) -> None:
    """With the default ON, a plain read of the old cut is refused (the V6 shape)."""
    got = _outcome(lambda: spark.read.format("delta").option("versionAsOf", version)
                   .load(table).collect())
    assert got[0] == "AnalysisException" and "BEYOND_DELETED_FILE_RETENTION" in got[1], got


def _idle_week_then_part3(spark: SparkSession, s: SilverJobConfig, root: Path) -> None:
    assert _age_lake_logs(root, 8) > 0
    _append(spark, s, fixture_df(spark, PARTS[2]))
    _stream(spark, s)


def _cut(row: Any) -> tuple[int, int, int, int]:
    return tuple(int(row[f"{k}_version"]) for k in gd.CUT_KEYS)  # type: ignore[return-value]


# --- D1 A: verify ----------------------------------------------------------------------------

def test_verify_reads_8_day_old_replay_and_gold_cuts(
        spark: SparkSession, cut_lake: GoldJobConfig, tmp_path: Path) -> None:
    lake = cut_lake
    s = lake.silver
    _idle_week_then_part3(spark, s, tmp_path / "lake")
    _default_on(spark)
    replays = [r.asDict() for r in spark.read.format("delta").load(s.replays_path).collect()]
    started = next(r for r in replays if r["phase"] == "started")
    assert int(started["silver_version"]) < dl.current_version(s.table_path)
    _refused_plainly(spark, s.table_path, int(started["silver_version"]))

    # replay_section alone (no setting): the old cut does not read -> not checkable
    out = _r12(spark, s)
    verdict, notes = orp.r12_verdict(out)
    assert [u["replay_id"] for u in out["unreadable_cuts"]] == ["rp-1"], out
    assert verdict.startswith("not checkable") and out["state_candidate"] is None, notes
    assert all(out[p]["violations"] == 0 for p in orp.PARTS), notes

    # verify's own entry points set it: the same cuts read, R12 and R13 PASS
    silver = verify_silver(spark, tmp_path / "run.json", s.table_path, s.late_path,
                           s.control_path, s.checkpoint_path, s.bronze_path, 7, s.dlq_path,
                           s.resolutions_path, s.replays_path, {"mode": "all"})
    assert spark.conf.get(TT_KEY) == "false"
    r12 = silver["dlq"]["r12"]
    assert r12["unreadable_cuts"] == [] and r12["heavy_checked"] == ["rp-1"], r12
    assert orp.r12_verdict(r12) == ("PASS", [])
    verdict, g = _r13(spark, lake)
    assert verdict == "PASS", (verdict, g.get("read_error"))


# --- D2 B: gold and replay resumed after more than 7 days ------------------------------------

def test_gold_resumed_at_an_8_day_old_cut(spark: SparkSession, cut_lake: GoldJobConfig,
                                          tmp_path: Path) -> None:
    lake = cut_lake
    s = lake.silver
    _append(spark, s, fixture_df(spark, PARTS[2][:4]))            # something new for run 3
    _stream(spark, s)

    def crash(step: str) -> None:
        if step == "match_results":
            raise Crash(step)

    with pytest.raises(Crash):
        gd.run_gold(spark, lake, None, after_step=crash)
    runs = spark.read.format("delta").load(lake.runs_path).where("run_id = 3").collect()
    assert {r["phase"] for r in runs} == {"started"}
    cut = _cut(runs[0])
    _append(spark, s, fixture_df(spark, PARTS[2][4:]))
    _idle_week_then_part3(spark, s, tmp_path / "lake")
    _default_on(spark)
    assert cut[0] < dl.current_version(s.table_path)
    _refused_plainly(spark, s.table_path, cut[0])
    out = gd.run_gold(spark, lake, None)
    assert (out["status"], out["run_id"]) == ("resumed", 3), out
    assert tuple(out["cut"][k] for k in gd.CUT_KEYS) == cut
    assert spark.conf.get(TT_KEY) == "false"
    verdict, g = _r13(spark, lake)
    assert verdict == "PASS", (verdict, g.get("read_error"))


def test_replay_resumed_at_an_8_day_old_cut(spark: SparkSession, tmp_path: Path) -> None:
    """Parts 1 and 2 streamed; replay rp-1 crashes after its silver write (so its started
    cut is a non-newest silver version); the lake sits 8 days; rp-1 is run again."""
    s = _cfg(tmp_path / "lake")
    for part in PARTS[:2]:
        _append(spark, s, fixture_df(spark, part))
        _stream(spark, s)

    def crash(step: str) -> None:
        if step == "silver":
            raise Crash(step)

    req = rp.ReplayRequest("rp-1", 2, ("bad_enum",))
    lease.acquire(s.lease_path, "rp-1")
    try:
        with pytest.raises(Crash):
            rp.run_replay(spark, s, req, after_step=crash)
        rows = spark.read.format("delta").load(s.replays_path).collect()
        assert {r["phase"] for r in rows} == {"started"}
        cut = _cut(rows[0])
        assert cut[0] < dl.current_version(s.table_path)        # its silver write is newer
        assert _age_lake_logs(tmp_path / "lake", 8) > 0
        _default_on(spark)
        _refused_plainly(spark, s.table_path, cut[0])
        out = rp.run_replay(spark, s, req)
    finally:
        lease.release(s.lease_path, "rp-1")
    assert out["status"] == "completed" and out["resumed"], out
    assert spark.conf.get(TT_KEY) == "false"
    r12 = _r12(spark, s)
    assert r12["unreadable_cuts"] == [] and r12["heavy_checked"] == ["rp-1"], r12
    assert orp.r12_verdict(r12) == ("PASS", [])
