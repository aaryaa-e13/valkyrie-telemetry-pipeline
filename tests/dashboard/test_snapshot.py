"""The snapshot (Phase 9): one release, whole, and only the simulator's matches. No Postgres here,
but for one test: these files may become public, so every refusal is planted by hand."""

from __future__ import annotations

import hashlib
import json
import shutil
from collections import Counter
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from dashboard import snapshot
from dashboard.postgres import PostgresSource
from dashboard.snapshot import FOLDER, NotOurs, SnapshotSource, write
from dashboard.source import SourceError
from dashboard.tables import TABLES, Answer, Release, as_table
from simulator.catalog import CHAMPIONS
from simulator.config import SimulatorConfig
from simulator.corrupt import choose_avro
from simulator.generator import generate_matches
from tests.dashboard.conftest import Args, Open, texts

MATCH = "3f2b8c1e-5d47-4a90-8b1c-2e9f7a6d5c4b"
AT = datetime(2026, 12, 1, tzinfo=UTC)
Tables = dict[str, pa.Table]
ROWS: dict[str, dict[str, Any]] = {
    "marts.champion_patch_stats": {
        "champion_id": CHAMPIONS[0], "patch_version": "14.3", "games": 2, "wins": 1,
        "win_rate": 0.5, "games_with_flags": 0},
    "marts.dim_patch": {"patch_version": "14.3", "released_at": AT},
    "marts.fct_match": {
        "match_id": MATCH, "patch_version": "14.3", "region": "EUW", "start_time": AT,
        "duration_s": None, "winning_team": None, "n_events": 3, "n_late": 0, "n_replayed": 0,
        "x_checks": ["X1"], "complete": False, "kills_without_player": 0,
        "deaths_without_player": 0, "purchases_without_player": 0},
    "marts.fct_player_match": {
        "match_id": MATCH, "picked_at": AT, "player_id": "p_000017", "champion_id": CHAMPIONS[0],
        "team": "blue", "kills": None, "deaths": None, "items": None, "gold_spent": None},
    "marts.player_flags": {
        "player_id": "p_000017", "n_matches": 3, "kills": 1, "expected_kills": 1.0, "score": 0.0,
        "flagged": False, "rule_version": 1},
    "ops.flag_changes": {
        "change_id": 1, "build_id": 1, "player_id": "p_000017", "flagged": False,
        "score_before": None, "score_after": None, "matches_before": None, "matches_after": None,
        "changed_at": AT}}


def tables(table: str = "", **changed: Any) -> Tables:
    """One row in every table; in `table`, a second one with other values."""
    out = {}
    for name, columns in TABLES.items():
        rows = [ROWS[name]] + ([{**ROWS[name], **changed}] if name == table else [])
        out[name] = as_table(name, [[r[c] for c in columns] for r in rows])
    return out


class Fixed:
    def __init__(self, data: Tables, note: str = "", equal: bool = True) -> None:
        self.answer = Answer(Release(4, 3, 9, AT, equal), data, note)

    def read(self) -> Answer:
        return self.answer


@pytest.fixture
def folder(tmp_path: Path) -> Path:
    write(Fixed(tables()), tmp_path / "snapshot")
    return tmp_path / "snapshot"


def test_there_and_back(folder: Path) -> None:
    answer = SnapshotSource(folder).read()
    assert answer == Fixed(tables()).answer
    assert sorted(f.name for f in folder.iterdir()) == sorted(
        [*(f"{n.partition('.')[2]}.parquet" for n in TABLES), "manifest.json"])
    manifest = json.loads((folder / "manifest.json").read_text())
    for said in manifest["tables"].values():
        assert said["rows"] == 1
        assert said["sha256"] == hashlib.sha256((folder / said["file"]).read_bytes()).hexdigest()
    assert manifest["release"] == {"build_id": 4, "load_id": 3, "gold_run_id": 9,
                                   "released_at": AT.isoformat(), "equal": True}


NOT_OURS = [
    # as the translator of real matches writes them (DR.2): any one of these is enough
    ("marts.fct_match", {"match_id": "rm_0123456789abcdef01234567"}),
    ("marts.fct_player_match", {"match_id": "rm_0123456789abcdef01234567"}),
    ("marts.fct_player_match", {"champion_id": "ch_266"}),
    ("marts.champion_patch_stats", {"champion_id": "ch_266"}),
    ("marts.fct_match", {"match_id": "EUW1_0000000000"}),
    ("marts.fct_match", {"match_id": MATCH.upper()}),
    ("marts.fct_match", {"match_id": MATCH + "\n"}),
    ("marts.fct_match", {"match_id": "m01"}),
    ("marts.fct_player_match", {"player_id": "Some Player"}),
    ("marts.fct_player_match", {"player_id": "p_17"}),
    ("marts.fct_player_match", {"player_id": "p_0000017"}),
    ("marts.fct_player_match", {"player_id": "p_\u0660\u0661\u0662\u0663\u0664\u0665"}),
    ("marts.player_flags", {"player_id": "0"}),
    ("ops.flag_changes", {"player_id": "xXx_p_000017"}),
    ("marts.fct_player_match", {"champion_id": "SomeChampion"})]


@pytest.mark.parametrize("table, changed", NOT_OURS)
def test_anything_else_is_refused_as_a_whole(table: str, changed: dict[str, str], folder: Path
                                             ) -> None:
    before = {f.name: f.read_bytes() for f in folder.iterdir()}
    with pytest.raises(NotOurs) as error:
        write(Fixed(tables(table, **changed)), folder)
    [(column, value)] = changed.items()
    assert f"1 of 2 rows of {table} have a {column}" in str(error.value)
    assert value not in str(error.value)                          # it could be a real player's name
    assert {f.name: f.read_bytes() for f in folder.iterdir()} == before
    assert [f.name for f in folder.parent.iterdir()] == ["snapshot"]


def test_a_real_match_with_our_players_is_still_refused() -> None:
    """A translated match has players p_000001 to p_000010: the players alone would pass."""
    data = tables("marts.fct_player_match", player_id="p_000001")
    snapshot.only_the_simulators(data)
    data["marts.fct_match"] = tables("marts.fct_match", match_id="rm_" + 24 * "a")[
        "marts.fct_match"]
    with pytest.raises(NotOurs):
        snapshot.only_the_simulators(data)


def test_only_a_quiet_release_that_equals_gold(tmp_path: Path) -> None:
    for bad, why in ((Fixed(tables(), note="A new build is running."), "A new build is running"),
                     (Fixed(tables(), equal=False), "found differences")):
        with pytest.raises(SourceError, match=why):
            write(bad, tmp_path / "snapshot")
    empty = tables()
    empty["marts.fct_match"] = empty["marts.fct_match"].slice(0, 0)
    with pytest.raises(NotOurs, match="there are no matches"):
        write(Fixed(empty), tmp_path / "snapshot")
    assert list(tmp_path.iterdir()) == []


def rewrite(folder: Path, change: Callable[[dict[str, Any]], object]) -> None:
    m = json.loads((folder / "manifest.json").read_text())
    change(m)
    (folder / "manifest.json").write_text(json.dumps(m))


def one_byte(folder: Path) -> None:
    file = folder / "fct_match.parquet"
    data = bytearray(file.read_bytes())
    data[len(data) // 2] ^= 1
    file.write_bytes(data)


@pytest.mark.parametrize("damage", [
    one_byte,
    lambda f: (f / "player_flags.parquet").unlink(),
    lambda f: (f / "manifest.json").write_text("{"),
    lambda f: rewrite(f, lambda m: m["tables"].pop("marts.dim_patch")),
    lambda f: rewrite(f, lambda m: m["tables"]["marts.fct_match"].update(rows=2)),
    lambda f: rewrite(f, lambda m: m.update(format=2)),
    lambda f: rewrite(f, lambda m: m.pop("example")),
    lambda f: rewrite(f, lambda m: m.pop("release"))])
def test_a_damaged_one_is_not_shown(damage: Callable[[Path], object], folder: Path) -> None:
    damage(folder)
    with pytest.raises(SourceError, match="The snapshot is not whole .* make dashboard-snapshot"):
        SnapshotSource(folder).read()


def test_real_matches_put_in_by_hand_are_not_shown(folder: Path) -> None:
    """With right checksums and all: reading checks the ids again."""
    file = folder / "fct_match.parquet"
    pq.write_table(tables("marts.fct_match", match_id="EUW1_0000000000")["marts.fct_match"], file)
    rewrite(folder, lambda m: m["tables"]["marts.fct_match"].update(
        rows=2, sha256=hashlib.sha256(file.read_bytes()).hexdigest()))
    with pytest.raises(NotOurs):
        SnapshotSource(folder).read()


def test_without_one_the_page_says_what_to_do(tmp_path: Path, show: Open) -> None:
    at = show("champions", snapshot=tmp_path / "none")
    assert at.error[0].value == "There is no snapshot yet: run make dashboard-snapshot."


def test_gold_with_a_missing_price_is_not_known(tmp_path: Path, show: Open) -> None:
    """Rules version 4 keeps a purchase without a price, and its sums are NULL (DR.3)."""
    write(Fixed(tables("marts.fct_player_match", player_id="p_000018", team="red", kills=2,
                       deaths=0, items=3, gold_spent=None)), tmp_path / "snapshot")
    [found] = [row for table in show("matches", snapshot=tmp_path / "snapshot").dataframe
               for row in table.value.to_dict("records") if row.get("Player") == "p_000018"]
    assert (found["Kills"], found["Deaths"], found["Items"], found["Gold"]) == (
        "2", "0", "3", "not known")


def test_the_fixture_lakes_matches_are_refused(released: Args, role: Args, tmp_path: Path) -> None:
    """m01 is no UUID, and a player 0 is no player of the simulator."""
    with pytest.raises(NotOurs, match="have a match_id .* have a player_id"):
        write(PostgresSource({**released, **role}), tmp_path / "snapshot")


@pytest.mark.parametrize("page", ["champions", "matches", "players"])
def test_the_one_in_git_can_be_shown(page: str, show: Open, monkeypatch: pytest.MonkeyPatch
                                     ) -> None:
    """A fresh clone shows the dashboard without Postgres."""
    monkeypatch.setenv("WAREHOUSE_PORT", "1")
    at = show(page, snapshot=FOLDER)
    assert not at.error and at.dataframe
    assert "saved snapshot of" in at.caption[0].value
    manifest = json.loads((FOLDER / "manifest.json").read_text())
    if manifest["example"]:
        assert "Example data" in at.info[0].value and "equals Spark's gold" not in texts(at)
    else:
        n = manifest["tables"]["marts.fct_match"]["rows"]
        assert f"**{n:,} simulated matches**" in texts(at)


def test_example_data_keeps_its_top(tmp_path: Path, show: Open) -> None:
    """Matches that Spark never saw did not go "through Kafka and Spark", so the page must not say
    it. They keep the five numbers and the line that says what they are."""
    shutil.copytree(FOLDER, tmp_path / "s")
    rewrite(tmp_path / "s", lambda m: m.update(example=True))
    at = show("champions", snapshot=tmp_path / "s")
    assert [m.label for m in at.metric] == ["Released (UTC)", "Age", "Build", "Load", "Gold run"]
    assert "Example data" in at.info[0].value and "From a saved snapshot" in at.caption[0].value
    assert "went through Kafka" not in texts(at) and "equals Spark's gold" not in texts(at)
    at = show("matches", snapshot=tmp_path / "s")
    assert at.warning and "damaged" not in texts(at)              # nobody damaged their events


def test_every_finding_in_git_comes_from_a_damaged_event() -> None:
    """The page says so (D9.7). The run is made again from its seed, without the events that the
    simulator damaged: what is left must have exactly the findings of the saved table. If a new
    snapshot fails here, its sentence on the page is not true either."""
    if json.loads((FOLDER / "manifest.json").read_text())["example"]:
        pytest.skip("example data: the page does not say it")
    # What decides the ids and the order of the events; its times and cheaters do not.
    cfg = SimulatorConfig(seed=10001, num_matches=3667, player_pool_size=3667,
                          items_per_player_min=0, items_per_player_max=1)
    damaged, want = 0, {}
    for match in generate_matches(cfg, AT):
        bad = choose_avro(match, cfg.seed, 0.005)
        damaged += len(bad)
        left = [e for e in match if e.event_id not in bad]
        types, team = Counter(e.event_type for e in left), Counter(e.team for e in left)
        want[match[0].match_id] = [name for name, wrong in (
            ("X1", not types["match_start"] or not types["match_end"]),
            ("X2", [e.match_seq for e in left] != list(range(1, len(left) + 1))),
            ("X3", team["blue"] != team["red"])) if wrong]
    table = pq.read_table(FOLDER / "fct_match.parquet")
    assert dict(zip(*(table.column(c).to_pylist() for c in ("match_id", "x_checks")), strict=True)
                ) == want
    assert (damaged, sum(map(bool, want.values()))) == (490, 469)
