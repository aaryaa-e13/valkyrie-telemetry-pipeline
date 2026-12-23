"""The test-only fault hook (streaming/faults.py, slice 6): inert unless BOTH vars are set.

K4: when inactive, hit() reads no environment, does no file I/O and creates no folder.
"""

from __future__ import annotations

import json
from collections.abc import Iterator
from pathlib import Path
from typing import Any

import pytest

from streaming import faults

ON = {"VALKYRIE_FAULTS_ENABLED": "1", "VALKYRIE_FAULT_POINT": "after_late",
      "VALKYRIE_FAULT_TAG": "t1"}


@pytest.fixture(autouse=True)
def _reset() -> Iterator[None]:
    yield
    faults._active = None


class NoEnv(dict[str, str]):
    """An environment that fails the test if anything reads it."""

    def get(self, *a: Any, **k: Any) -> Any:
        raise AssertionError("environment read while inactive")

    __getitem__ = get


@pytest.mark.parametrize("env", [
    {}, {"VALKYRIE_FAULT_POINT": "after_late"}, {"VALKYRIE_FAULT_TAG": "t1"},
    {**ON, "VALKYRIE_FAULTS_ENABLED": "true"}, {**ON, "VALKYRIE_FAULTS_ENABLED": "yes"},
    {**ON, "VALKYRIE_FAULTS_ENABLED": "0"}, {**ON, "VALKYRIE_FAULTS_ENABLED": ""},
], ids=["none", "point-only", "tag-only", "true", "yes", "zero", "empty"])
def test_inert_unless_both_are_set(env: dict[str, str]) -> None:
    assert faults.load(env) is None


def test_active_only_with_both() -> None:
    cfg = faults.load({**ON, "VALKYRIE_FAULT_DIR": "/x"})
    assert cfg is not None and cfg.point == "after_late"
    assert cfg.marker == Path("/x/t1/after_late.reached")
    assert faults.load(ON).marker_dir == Path("/data/faults/t1")  # type: ignore[union-attr]


@pytest.mark.parametrize("env", [
    {"VALKYRIE_FAULTS_ENABLED": "1"},             # enabled, no point: never silently inert
    {**ON, "VALKYRIE_FAULT_POINT": "inside_spark"}, {**ON, "VALKYRIE_FAULT_POINT": ""},
    {**ON, "VALKYRIE_FAULT_TAG": ""}, {**ON, "VALKYRIE_FAULT_TAG": "../x"},
])
def test_enabled_with_a_bad_point_or_tag_refuses(env: dict[str, str]) -> None:
    with pytest.raises(faults.FaultSetupError):
        faults.load(env)


def test_inert_run_creates_no_faults_dir_and_reads_no_env(tmp_path: Path,
                                                          monkeypatch: pytest.MonkeyPatch) -> None:
    """K4: configure() with no fault env; then every hook call is free."""
    assert faults.configure({"VALKYRIE_FAULT_DIR": str(tmp_path / "faults")}) is None
    monkeypatch.setattr(faults.os, "environ", NoEnv())
    monkeypatch.setattr(faults, "fire", lambda *a, **k: pytest.fail("fired while inert"))
    for point in faults.POINTS:
        for batch in range(50):
            faults.hit(point, batch, 5, 5)
    assert not (tmp_path / "faults").exists()
    assert list(tmp_path.iterdir()) == []


def test_partial_env_warns_and_stays_inert(caplog: pytest.LogCaptureFixture) -> None:
    assert faults.configure({"VALKYRIE_FAULT_POINT": "after_late"}) is None
    assert "partially set" in caplog.text


def test_active_warns_loudly(caplog: pytest.LogCaptureFixture,
                             capsys: pytest.CaptureFixture[str]) -> None:
    faults.configure(ON)
    assert "FAULT INJECTION ACTIVE point=after_late" in caplog.text
    assert "FAULT INJECTION ACTIVE" in capsys.readouterr().err


def test_hit_fires_only_at_its_point_and_with_both_kinds(monkeypatch: pytest.MonkeyPatch,
                                                         tmp_path: Path) -> None:
    calls: list[tuple[Any, ...]] = []
    monkeypatch.setattr(faults, "fire", lambda *a, **k: calls.append(a))
    faults.configure({**ON, "VALKYRIE_FAULT_DIR": str(tmp_path)})
    faults.hit("after_silver", 3, 5, 5)       # other point
    faults.hit("after_late", 3, 0, 5)         # no late rows
    faults.hit("after_late", 3, 5, 0)         # no on-time rows
    assert calls == []
    faults.hit("after_late", 3, 5, 7)
    assert [(c[1], c[2], c[3]) for c in calls] == [(3, 5, 7)]


def test_fire_writes_the_marker_holds_then_falls_back_once(tmp_path: Path) -> None:
    cfg = faults.FaultConfig("after_silver", tmp_path / "t1", hold_s=1.0)
    t = [0.0]
    sleeps: list[float] = []
    killed: list[bool] = []

    def sleep(s: float) -> None:
        sleeps.append(s)
        t[0] += s

    assert faults.fire(cfg, 9, 2, 3, killer=lambda: killed.append(True), sleep=sleep,
                       clock=lambda: t[0]) is True
    rec = json.loads(cfg.marker.read_text())
    assert (rec["point"], rec["batch_id"], rec["late_rows"], rec["ontime_rows"]) == \
        ("after_silver", 9, 2, 3)
    assert killed == [True] and 19 <= len(sleeps) <= 21      # held ~1 s in 50 ms steps
    # The marker makes it fire at most once (a replay or a restart passes through).
    assert faults.fire(cfg, 9, 2, 3, killer=lambda: killed.append(True)) is False
    assert killed == [True]
    assert sorted(p.name for p in cfg.marker_dir.iterdir()) == ["after_silver.reached"]


# --- slice 5: points per process, after_dlq needs DLQ rows, step hooks ---------------------

def test_every_point_belongs_to_exactly_one_process() -> None:
    sets = list(faults.PROCESS_POINTS.values())
    assert sorted(p for s in sets for p in s) == sorted(faults.POINTS)
    assert len(set(faults.POINTS)) == len(faults.POINTS)
    for proc, steps in faults.STEP_POINTS.items():
        assert sorted(steps.values()) == sorted(faults.PROCESS_POINTS[proc])


@pytest.mark.parametrize(("process", "point"), [
    ("silver", "replay_after_start"), ("silver", "gold_after_tables"),
    ("replay", "after_dlq"), ("replay", "gold_after_first_table"),
    ("gold", "after_late"), ("gold", "replay_after_data")])
def test_a_point_of_another_process_refuses(process: str, point: str) -> None:
    with pytest.raises(faults.FaultSetupError, match=f"process {process}"):
        faults.configure({**ON, "VALKYRIE_FAULT_POINT": point}, process=process)


def test_after_dlq_needs_dlq_rows_and_records_them(monkeypatch: pytest.MonkeyPatch,
                                                   tmp_path: Path) -> None:
    calls: list[tuple[Any, ...]] = []
    monkeypatch.setattr(faults, "fire", lambda *a, **k: calls.append((*a, k)))
    faults.configure({**ON, "VALKYRIE_FAULT_POINT": "after_dlq",
                      "VALKYRIE_FAULT_DIR": str(tmp_path)})
    faults.hit("after_dlq", 4, 5, 5)                  # no DLQ rows
    faults.hit("after_dlq", 4, 5, 5, dlq_rows=0)
    faults.hit("after_dlq", 4, 0, 5, dlq_rows=3)      # no late rows
    assert calls == []
    faults.hit("after_dlq", 4, 5, 6, dlq_rows=3)
    assert [(c[1], c[2], c[3], c[4]) for c in calls] == [
        (4, 5, 6, {"dlq_rows": 3, "resolutions": None})]


def test_the_other_silver_points_ignore_dlq_rows(monkeypatch: pytest.MonkeyPatch,
                                                 tmp_path: Path) -> None:
    calls: list[tuple[Any, ...]] = []
    monkeypatch.setattr(faults, "fire", lambda *a, **k: calls.append(k))
    faults.configure({**ON, "VALKYRIE_FAULT_DIR": str(tmp_path)})     # after_late
    faults.hit("after_late", 3, 5, 7)                                  # 0 DLQ rows: fires
    assert calls == [{"dlq_rows": None, "resolutions": None}]


def test_fire_records_dlq_rows_only_when_given(tmp_path: Path) -> None:
    for point, extra in (("after_dlq", {"dlq_rows": 4}), ("after_late", {})):
        cfg = faults.FaultConfig(point, tmp_path / point, hold_s=0.0)
        faults.fire(cfg, 2, 1, 1, killer=lambda: None, **extra)   # type: ignore[arg-type]
        rec = json.loads(cfg.marker.read_text())
        assert ("dlq_rows" in rec) == bool(extra) and rec.get("dlq_rows") == extra.get(
            "dlq_rows")


def test_step_hook_is_none_when_inert_or_for_another_process() -> None:
    assert faults.configure({}, process="replay") is None
    assert faults.step_hook("replay", "rp-1") is None
    faults.configure({**ON, "VALKYRIE_FAULT_POINT": "gold_after_tables"}, process="gold")
    assert faults.step_hook("replay", "rp-1") is None
    assert faults.step_hook("gold") is not None


@pytest.mark.parametrize(("process", "point", "step"), [
    ("replay", "replay_after_start", "started"), ("replay", "replay_after_data", "late"),
    ("replay", "replay_after_resolutions", "resolutions"),
    ("gold", "gold_after_first_table", "match_results"),
    ("gold", "gold_after_tables", "champion_patch_stats")])
def test_step_hook_fires_only_at_its_step(tmp_path: Path, process: str, point: str,
                                          step: str) -> None:
    cfg = faults.FaultConfig(point, tmp_path / "t1", hold_s=0.0)
    killed: list[bool] = []
    hook = faults.StepHook(cfg, process, "x-1", killer=lambda: killed.append(True))
    others = [s for s in ("started", "silver", "late", "resolutions", "completed",
                          "match_results", "champion_patch_stats") if s != step]
    for s in others:
        hook(s)
    assert killed == [] and not cfg.marker.exists()
    hook.ident = 7 if process == "gold" else "rp-9"
    hook(step)
    rec = json.loads(cfg.marker.read_text())
    assert (rec["point"], rec["process"], rec["step"], rec["id"]) == (
        point, process, step, hook.ident)
    assert killed == [True]
    hook(step)                                         # fires at most once per tag
    assert killed == [True]


def test_mapped_steps_are_the_jobs_own_step_names() -> None:
    """A renamed step in replay.py or gold.py would silently disable its kill point."""
    import ast

    root = Path(__file__).resolve().parents[2] / "streaming"
    for proc, mod in (("replay", "replay.py"), ("gold", "gold.py")):
        tree = ast.parse((root / mod).read_text(encoding="utf-8"))
        steps = next(ast.literal_eval(n.value) for n in ast.walk(tree)
                     if isinstance(n, ast.Assign)
                     and any(isinstance(t, ast.Name) and t.id == "STEPS" for t in n.targets))
        assert set(faults.STEP_POINTS[proc]) <= set(steps), (proc, steps)


def test_inert_step_hooks_read_no_env(monkeypatch: pytest.MonkeyPatch) -> None:
    assert faults.configure({}, process="gold") is None
    monkeypatch.setattr(faults.os, "environ", NoEnv())
    assert faults.step_hook("gold") is None and faults.step_hook("replay", "r") is None
