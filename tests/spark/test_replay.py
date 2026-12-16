"""Phase 3 slice 3: streaming/replay.py on lakes built by the real stream (D3.8).

Runs inside the Spark image (make test-spark SPARK_TESTS=tests/spark/test_replay.py).
Every table and checkpoint lives in pytest's tmp_path. Plan: docs/plans/
phase3-slice3-plan.md sections 3, 4 and 6.3 (real path).

Two lakes, each built once per module and copied per test:
* `sea`: two stream runs. Run 1 = good rows (the snapshot batch, no watermark). Run 2 =
  batch 1 with a wm: two SEA rows (one older than the wm -> replayed to LATE, one newer
  -> SILVER), one still-failing bad_enum (team "green"), one keyless not_json, a good row.
* `fixture`: the slice 2 fixture run (config.bad.yaml, covering seed 157) through the
  real stream: replay of bad_enum resolves exactly its new_region match.
"""

from __future__ import annotations

import json
import shutil
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402

from common import delta_log as dl  # noqa: E402
from common.manifest_reader import load_manifest  # noqa: E402
from streaming import lease  # noqa: E402
from streaming import replay as rp  # noqa: E402
from streaming.config import SilverJobConfig  # noqa: E402
from tests.gates_corpus import ev  # noqa: E402
from tests.spark.dlq_helpers import _cfg, _load  # noqa: E402
from tests.spark.test_dlq_oracle import (  # noqa: E402
    FIXTURE,
    MESSAGES,
    _append,
    _run_stream,
    fixture_df,
    kafka_df,
)

NOW = datetime.now(UTC).replace(microsecond=0)
T1 = NOW - timedelta(hours=1)            # run 1's events
TABLES = ("table_path", "late_path", "dlq_path", "resolutions_path", "replays_path",
          "control_path")


def _msg(off: int, d: dict[str, Any] | bytes, when: datetime) -> tuple[int, bytes, datetime,
                                                                      bytes]:
    value = d if isinstance(d, bytes) else json.dumps(d).encode()
    return off, value, when + timedelta(seconds=1), b"m-1"


def _versions(cfg: SilverJobConfig) -> dict[str, int | None]:
    return {t: dl.current_version(getattr(cfg, t)) for t in TABLES}


def _req(rid: str = "rp-1", reasons: tuple[str, ...] = ("bad_enum",)) -> rp.ReplayRequest:
    return rp.ReplayRequest(rid, 2, reasons)


def _by_id(spark: SparkSession, path: str) -> dict[str, dict[str, Any]]:
    return {r["event_id"]: r for r in _load(spark, path)}


@pytest.fixture(scope="module")
def sea_base(spark: SparkSession, tmp_path_factory: pytest.TempPathFactory) -> Path:
    root = tmp_path_factory.mktemp("sea") / "lake"
    cfg = _cfg(root)
    _append(spark, cfg, kafka_df(spark, [
        _msg(0, ev("g-1", when=T1 + timedelta(minutes=10)), T1 + timedelta(minutes=10)),
        _msg(1, ev("g-2", when=T1 + timedelta(minutes=12)), T1 + timedelta(minutes=12))]))
    _run_stream(spark, cfg)                    # batch 0: the snapshot, wm NULL
    old, new = T1 + timedelta(minutes=1), T1 + timedelta(minutes=30)
    _append(spark, cfg, kafka_df(spark, [
        _msg(2, ev("s-old", when=old, region="SEA"), old),       # <= wm -> late
        _msg(3, ev("s-new", when=new, region="SEA"), new),       # >  wm -> silver
        _msg(4, ev("b-team", when=new, kind="champion_pick", team="green"), new),
        _msg(5, b"{not json", new),                               # keyless, not_json
        _msg(6, ev("g-3", when=new), new)]))
    _run_stream(spark, cfg)                    # batch 1: wm = m_0 - 60 s
    return root


@pytest.fixture
def sea(sea_base: Path, tmp_path: Path) -> Iterator[SilverJobConfig]:
    shutil.copytree(sea_base, tmp_path / "lake")
    yield _cfg(tmp_path / "lake")


def _replay(spark: SparkSession, cfg: SilverJobConfig, req: rp.ReplayRequest,
            **kw: Any) -> dict[str, Any]:
    lease.acquire(cfg.lease_path, req.replay_id)
    try:
        return rp.run_replay(spark, cfg, req, **kw)
    finally:
        if lease.read(cfg.lease_path) is not None:
            lease.force_release(cfg.lease_path)


# --- the lake is what the test means -------------------------------------------------------

def test_the_sea_lake_is_as_designed(spark: SparkSession, sea: SilverJobConfig) -> None:
    d = {r["dlq_key"]: r for r in _load(spark, sea.dlq_path)}
    keyed = {k: (r["reason_code"], r["silver_batch_id"], r["watermark_used"] is not None)
             for k, r in d.items() if r["key_kind"] == "event_id"}
    assert keyed == {"id:s-old": ("bad_enum", 1, True), "id:s-new": ("bad_enum", 1, True),
                     "id:b-team": ("bad_enum", 1, True)}
    assert [r["reason_code"] for r in d.values() if r["key_kind"] == "offset"] == ["not_json"]
    wm = d["id:s-old"]["watermark_used"]
    assert d["id:s-old"]["event_time"] <= wm < d["id:s-new"]["event_time"]
    assert set(_by_id(spark, sea.table_path)) == {"g-1", "g-2", "g-3"}


# --- the happy path ------------------------------------------------------------------------

def test_replay_moves_the_sea_rows_by_their_batch_watermark(spark: SparkSession,
                                                            sea: SilverJobConfig) -> None:
    v0 = _versions(sea)
    dlq_rows = {r["event_id"]: r for r in _load(spark, sea.dlq_path) if r["event_id"]}
    out = _replay(spark, sea, _req(reasons=("bad_enum", "not_json")))
    assert out["status"] == "completed" and not out["resumed"]
    c = out["counts"]
    assert (c["selected"], c["passed"], c["to_silver"], c["to_late"], c["still_rejected"],
            c["not_replayable_keyless"]) == (3, 2, 1, 1, 1, 1)
    s, late = _by_id(spark, sea.table_path), _by_id(spark, sea.late_path)
    assert (s["s-new"]["origin"], s["s-new"]["replay_id"]) == ("replay", "rp-1")
    assert (late["s-old"]["origin"], late["s-old"]["replay_id"]) == ("replay", "rp-1")
    assert "s-old" not in s and "s-new" not in late and "b-team" not in s
    for eid, row in (("s-new", s["s-new"]), ("s-old", late["s-old"])):
        x = dlq_rows[eid]
        assert (row["silver_query_id"], row["silver_batch_id"], row["kafka_offset"],
                row["kafka_timestamp"], row["bronze_ingest_time"], row["region"],
                row["quality_flags"]) == (x["silver_query_id"], x["silver_batch_id"],
                                          x["kafka_offset"], x["kafka_timestamp"],
                                          x["bronze_ingest_time"], "SEA", [])
        assert row["event_date"] == row["event_time"].date()
    wm = dlq_rows["s-old"]["watermark_used"]
    assert late["s-old"]["watermark_used"] == wm
    assert late["s-old"]["lag_behind_wm_ms"] == int(
        (wm - late["s-old"]["event_time"]).total_seconds() * 1000)
    for eid in ("g-1", "g-3"):
        assert s[eid]["origin"] is None and s[eid]["replay_id"] is None
    res = {r["dlq_key"]: r for r in _load(spark, sea.resolutions_path)}
    assert {k: (r["resolved_to"], r["resolved_by"], r["replay_id"], r["rules_version_used"])
            for k, r in res.items()} == {"id:s-new": ("silver", "replay", "rp-1", 2),
                                         "id:s-old": ("late", "replay", "rp-1", 2)}
    # The audit rows: before and after counts, both cuts.
    rows = {r["phase"]: r for r in _load(spark, sea.replays_path)}
    assert set(rows) == {"started", "completed"}
    st, co = rows["started"], rows["completed"]
    assert (st["silver_version"], st["late_version"], st["dlq_version"],
            st["resolutions_version"]) == (v0["table_path"], v0["late_path"], v0["dlq_path"],
                                           v0["resolutions_path"])
    v1 = _versions(sea)
    assert (co["silver_version"], co["late_version"], co["dlq_version"],
            co["resolutions_version"]) == (v1["table_path"], v1["late_path"], v1["dlq_path"],
                                           v1["resolutions_path"])
    assert co["counts"]["after:silver_rows"] - st["counts"]["silver_rows"] == 1
    assert co["counts"]["after:late_rows"] - st["counts"]["late_rows"] == 1
    assert st["counts"]["d_open"] - co["counts"]["after:d_open"] == 2
    assert (st["counts"]["d_open:bad_enum"], co["counts"]["after:d_open:bad_enum"]) == (3, 1)
    assert st["silver_checkpoint_committed"] == co["silver_checkpoint_committed"] == 1
    # Never the control table or the DLQ; every replay commit carries its userMetadata.
    assert (v1["control_path"], v1["dlq_path"]) == (v0["control_path"], v0["dlq_path"])
    for t in ("table_path", "late_path", "resolutions_path", "replays_path"):
        assert v1[t] > v0[t]
        for v in range(v0[t] + 1, v1[t] + 1):
            infos = [a["commitInfo"] for a in dl.read_commit(getattr(sea, t), v)
                     if "commitInfo" in a]
            assert [i.get("userMetadata") for i in infos] == ["replay:rp-1"], (t, v)


def test_the_same_id_again_writes_nothing(spark: SparkSession, sea: SilverJobConfig) -> None:
    _replay(spark, sea, _req())
    v = _versions(sea)
    again = _replay(spark, sea, _req())
    assert again["status"] == "already_completed"
    assert _versions(sea) == v


def test_a_new_id_after_it_selects_only_the_still_failing_row(spark: SparkSession,
                                                              sea: SilverJobConfig) -> None:
    _replay(spark, sea, _req())
    v = _versions(sea)
    out = _replay(spark, sea, _req("rp-2"))
    c = out["counts"]
    assert (c["selected"], c["passed"], c["still_rejected"]) == (1, 0, 1)
    now = _versions(sea)
    assert {t: now[t] - v[t] for t in TABLES} == {
        "table_path": 0, "late_path": 0, "dlq_path": 0, "resolutions_path": 0,
        "replays_path": 2, "control_path": 0}


def test_the_same_id_with_a_different_selection_is_refused(spark: SparkSession,
                                                           sea: SilverJobConfig) -> None:
    _replay(spark, sea, _req())
    with pytest.raises(rp.ReplayRefused, match="differs: use a new id"):
        _replay(spark, sea, _req(reasons=("bad_enum", "out_of_range")))


# --- refusals ----------------------------------------------------------------------------

def test_without_the_lease_or_with_another_holder_it_refuses(spark: SparkSession,
                                                            sea: SilverJobConfig) -> None:
    v = _versions(sea)
    with pytest.raises(rp.ReplayRefused, match="not held"):
        rp.run_replay(spark, sea, _req())
    lease.acquire(sea.lease_path, "rp-other")
    with pytest.raises(rp.ReplayRefused, match="held by rp-other"):
        rp.run_replay(spark, sea, _req())
    assert _versions(sea) == v


def test_a_batch_in_flight_is_refused_until_the_stream_finishes_it(
        spark: SparkSession, sea: SilverJobConfig) -> None:
    """P == C + 1 (T == C + 1): made by deleting commits/1, the D2.2 technique."""
    (Path(sea.checkpoint_path) / "commits" / "1").unlink()
    (Path(sea.checkpoint_path) / "commits" / ".1.crc").unlink(missing_ok=True)
    v = _versions(sea)
    with pytest.raises(rp.ReplayRefused, match=r"planned \(P\) 1, committed \(C\) 0, "
                                               r"control txn \(T\) 1.*finishes batch 1"):
        _replay(spark, sea, _req())
    assert _versions(sea) == v
    _run_stream(spark, sea)                       # the stream re-runs batch 1 (no-op writes)
    assert _versions(sea) == v
    assert _replay(spark, sea, _req())["status"] == "completed"


def test_a_crashed_batch_without_its_control_row_is_refused(
        spark: SparkSession, sea: SilverJobConfig, monkeypatch: pytest.MonkeyPatch) -> None:
    """P == C + 1 with T == C: batch 2 failed before its control row."""
    from streaming import silver

    _append(spark, sea, kafka_df(spark, [_msg(7, ev("g-4", when=NOW), NOW)]))

    def boom(*_a: Any, **_k: Any) -> Any:
        raise RuntimeError("crash before the control row")

    monkeypatch.setattr(silver, "write_control_row", boom)
    assert silver.prepare_silver(spark, sea) == "resume"
    q = silver.start_silver_query(spark, sea, trigger={"availableNow": True})
    with pytest.raises(Exception, match="crash before the control row"):
        q.awaitTermination(300)
    with pytest.raises(rp.ReplayRefused, match=r"planned \(P\) 2, committed \(C\) 1, "
                                               r"control txn \(T\) 1"):
        _replay(spark, sea, _req())


def test_a_moved_checkpoint_at_the_end_writes_no_completed_row_then_a_rerun_finishes(
        spark: SparkSession, sea: SilverJobConfig) -> None:
    cp = Path(sea.checkpoint_path)

    def move(step: str) -> None:
        if step == "resolutions":
            for d in ("offsets", "commits"):
                shutil.copy(cp / d / "1", cp / d / "2")

    with pytest.raises(rp.ReplayRefused):
        _replay(spark, sea, _req(), after_step=move)
    assert {r["phase"] for r in _load(spark, sea.replays_path)} == {"started"}
    for d in ("offsets", "commits"):
        (cp / d / "2").unlink()
    out = _replay(spark, sea, _req())
    assert out["status"] == "completed" and out["resumed"]


def test_missing_replay_columns_are_refused(spark: SparkSession, tmp_path: Path) -> None:
    """Silver/late from before slice 3 (no origin/replay_id): the stream's start-up must
    upgrade them first."""
    from pyspark.sql.types import StructType

    from streaming import silver as sv
    from tests.spark.silver_helpers import _bronze
    from tests.spark.silver_helpers import _cfg as _scfg

    cfg = _scfg(tmp_path / "lake")
    _bronze(spark, cfg, [])
    bronze = spark.read.format("delta").load(cfg.bronze_path)
    names = {f.name for f in sv.REPLAY_FIELDS}
    for path, schema, part, what in (
            (cfg.table_path, sv.silver_schema(bronze), sv.PARTITION_COLUMN, "silver"),
            (cfg.late_path, sv.late_schema(bronze), None, "silver late")):
        sv._ensure_table(spark, path, StructType(
            [f for f in schema.fields if f.name not in names]), part, what)
    with pytest.raises(rp.ReplayRefused, match="lacks .*origin"):
        rp.check_replay_columns(spark, cfg)


# --- crash at each step, then a re-run of the same id == a crash-free run ------------------

def _state(spark: SparkSession, cfg: SilverJobConfig) -> dict[str, Any]:
    rows = {r["phase"]: r for r in _load(spark, cfg.replays_path)}
    stable = ("selected", "passed", "to_silver", "to_late", "still_rejected",
              "not_replayable_keyless")
    return {
        "silver": sorted((r["event_id"], r["origin"], r["replay_id"], r["silver_batch_id"])
                         for r in _load(spark, cfg.table_path)),
        "late": sorted((r["event_id"], r["origin"], r["replay_id"], r["silver_batch_id"])
                       for r in _load(spark, cfg.late_path)),
        "resolutions": sorted((r["dlq_key"], r["resolved_to"], r["replay_id"])
                              for r in _load(spark, cfg.resolutions_path)),
        "phases": sorted(rows),
        "counts": {k: v for k, v in rows["completed"]["counts"].items()
                   if k in stable or k.startswith("after:")},
    }


@pytest.mark.parametrize("step", ["started", "silver", "late", "resolutions"])
def test_a_crash_after_each_step_then_a_rerun_equals_a_crash_free_run(
        spark: SparkSession, sea_base: Path, tmp_path: Path, step: str) -> None:
    shutil.copytree(sea_base, tmp_path / "clean")
    shutil.copytree(sea_base, tmp_path / "crash")
    clean, crash = _cfg(tmp_path / "clean"), _cfg(tmp_path / "crash")
    _replay(spark, clean, _req())

    def boom(s: str) -> None:
        if s == step:
            raise RuntimeError(f"crash after {s}")

    with pytest.raises(RuntimeError, match=f"crash after {step}"):
        _replay(spark, crash, _req(), after_step=boom)
    assert "completed" not in {r["phase"] for r in _load(spark, crash.replays_path)}
    out = _replay(spark, crash, _req())
    assert out["status"] == "completed" and out["resumed"]
    assert _state(spark, crash) == _state(spark, clean)


def test_every_step_hook_runs_when_no_row_goes_to_late(spark: SparkSession,
                                                       tmp_path: Path) -> None:
    """Slice 5 pin: after_step('late') runs even when the late class is empty (no MERGE,
    no commit), so the replay_after_data kill point fires on data like tiny-sea's, where
    every SEA row is on time and goes to silver."""
    cfg = _cfg(tmp_path / "lake")
    _append(spark, cfg, kafka_df(spark, [
        _msg(0, ev("g-1", when=T1 + timedelta(minutes=10)), T1 + timedelta(minutes=10))]))
    _run_stream(spark, cfg)                    # batch 0: the snapshot, wm NULL
    new = T1 + timedelta(minutes=30)
    _append(spark, cfg, kafka_df(spark, [
        _msg(1, ev("s-new", when=new, region="SEA"), new),       # > wm -> silver on replay
        _msg(2, ev("g-2", when=new), new)]))
    _run_stream(spark, cfg)                    # batch 1: wm = m_0 - 60 s
    late_v = dl.current_version(cfg.late_path)
    steps: list[str] = []
    out = _replay(spark, cfg, _req(), after_step=steps.append)
    assert steps == list(rp.STEPS)
    c = out["counts"]
    assert (c["passed"], c["to_silver"], c["to_late"], c["late_inserted"]) == (1, 1, 0, 0)
    assert dl.current_version(cfg.late_path) == late_v      # the empty class wrote nothing


# --- the real bad-data run (slice 2 fixture) -----------------------------------------------

def test_the_fixture_run_replay_resolves_exactly_its_new_region_match(
        spark: SparkSession, tmp_path: Path) -> None:
    cfg = _cfg(tmp_path / "lake")
    _append(spark, cfg, fixture_df(spark, MESSAGES))
    _run_stream(spark, cfg)
    path = tmp_path / "run.json"
    path.write_text(json.dumps(FIXTURE["manifest"]), encoding="utf-8")
    bd = load_manifest(path).bad_data
    assert bd is not None and bd.bad_events is not None
    region = {eid for eid, b in bd.bad_events.items() if b.kind == "new_region"}
    other_enum = {eid for eid, b in bd.bad_events.items()
                  if b.kind != "new_region" and b.expected_class == "dlq"
                  and b.expected_code == "bad_enum" and b.expected_key_kind == "id"}
    assert region and other_enum
    out = _replay(spark, cfg, _req())
    res = {r["event_id"] for r in _load(spark, cfg.resolutions_path)}
    assert res == region
    c = out["counts"]
    assert (c["selected"], c["passed"], c["still_rejected"]) == (
        len(region) + len(other_enum), len(region), len(other_enum))
    accepted = set(_by_id(spark, cfg.table_path)) | set(_by_id(spark, cfg.late_path))
    assert region <= accepted and not (other_enum & accepted)
