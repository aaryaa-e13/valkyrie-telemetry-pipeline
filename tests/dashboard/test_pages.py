"""Every number on every page, against SQL that is written here and not in the dashboard (Phase 9).

Three cases: the simulator's matches from Postgres, the same release from a snapshot, and the
warehouse tests' fixture lake with its odd rows (a player 0, matches of two)."""

from __future__ import annotations

import json
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pandas as pd
import pytest
from streamlit.testing.v1 import AppTest

from dashboard import snapshot
from dashboard.numbers import X_CHECKS, Z95
from dashboard.postgres import PostgresSource
from tests.dashboard.conftest import APP, Args, Open, texts
from tests.dashboard.warehouses import simulated
from tests.warehouse.pipelines import execute, query

Draw = Callable[[str], AppTest]
CASES = ("postgres", "snapshot", "fixture lake")
NOT_KNOWN = "not known"


@pytest.fixture(scope="module")
def warehouse(role: Args, tmp_path_factory: pytest.TempPathFactory) -> Iterator[tuple[Args, Path]]:
    """Two releases of the simulator's matches, and a snapshot of the second. A flag that went, of a
    player without a score, is added by hand: chance does not make one."""
    tmp = tmp_path_factory.mktemp("simulated")
    with simulated(tmp) as db:
        execute(db, "insert into ops.flag_changes (build_id, load_id, player_id, flagged, "
                    "score_before, matches_before, rule_version) "
                    "values (2, 2, 'p_000001', false, 4.25, 3, 1)")
        snapshot.write(PostgresSource({**db, **role}), tmp / "snapshot")
        yield db, tmp / "snapshot"


@pytest.fixture(params=CASES)
def case(request: pytest.FixtureRequest, show: Open) -> tuple[Args, Draw]:
    """(the database that SQL asks, how to draw a page)."""
    if request.param == "fixture lake":
        db = request.getfixturevalue("released")
        return db, lambda page: show(page, db)
    db, folder = request.getfixturevalue("warehouse")
    if request.param == "snapshot":
        return db, lambda page: show(page, snapshot=folder)
    return db, lambda page: show(page, db)


def chart_data(at: AppTest) -> list[list[dict[str, Any]]]:
    """The values in the page's chart, as the browser gets them."""
    [chart] = at.get("vega_lite_chart")
    spec = json.loads(chart.proto.spec)
    return [layer["data"]["values"] for layer in spec["layer"] if "values" in layer.get("data", {})
            ] + ([spec["data"]["values"]] if "values" in spec.get("data", {}) else [])


def metrics(at: AppTest) -> dict[str, str]:
    return {m.label: m.value for m in at.metric}


def said(value: Any) -> str:
    return NOT_KNOWN if value is None else f"{value:,}" if isinstance(value, int) else str(value)


@pytest.mark.parametrize("page", ["champions", "matches", "players"])
def test_the_left_side(case: tuple[Args, Draw], page: str, request: pytest.FixtureRequest) -> None:
    """What this is and where the code is, on every page. "Simulated" only where that is checked:
    a live warehouse could hold anything."""
    left = "\n".join(m.value for m in case[1](page).sidebar.markdown)
    assert "none is lost and none is counted twice" in left
    assert "(https://github.com/aaryaa-e13/valkyrie-telemetry-pipeline)" in left
    assert ("All matches here are simulated." in left) == ("[snapshot-" in request.node.name
                                                           or "-snapshot]" in request.node.name)


def test_a_page_can_be_the_first_one_of_a_fresh_server(released: Args, show: Open) -> None:
    """Somebody opens /matches before anybody opened the start page. With a folder `pages` next to
    the start file, Streamlit showed a menu of file names then."""
    show("champions", released)                                   # only for its settings
    at = AppTest.from_file(str(APP), default_timeout=60)
    at.switch_page("../pages/matches.py").run()
    assert at.title[0].value == "Matches" and not at.exception
    assert not (APP.parent / "pages").exists()


STRIP = {"Released (UTC)", "Age", "Build", "Load", "Gold run"}


@pytest.mark.parametrize("page", ["champions", "matches", "players"])
def test_the_strip(case: tuple[Args, Draw], page: str, request: pytest.FixtureRequest) -> None:
    """Five numbers about the release for the live warehouse. For a saved snapshot none of them, but
    one sentence that says what this is, with the matches counted."""
    db, draw = case
    at = draw(page)
    [s] = query(db, "select s.build_id, s.load_id, s.gold_run_id, to_char(s.released_at, "
                    "'YYYY-MM-DD HH24:MI') as at, to_char(s.released_at, 'FMDD FMMonth YYYY') "
                    "as day, (select count(*) from marts.fct_match)::int as matches "
                    "from ops.status as s")
    shown = metrics(at)
    if request.node.callspec.params["case"] != "snapshot":
        assert (shown["Released (UTC)"], shown["Build"], shown["Load"], shown["Gold run"]) == (
            s["at"], str(s["build_id"]), str(s["load_id"]), str(s["gold_run_id"]))
        assert " min" in shown["Age"]
        assert "simulated matches" not in at.main.markdown[0].value
    else:
        assert not STRIP & set(shown)
        first = at.main.markdown[0].value
        assert first.startswith(f"These **{s['matches']:,} simulated matches** went through Kafka")
        assert "no event was lost or counted twice" in first and "](https://github.com/" in first
        assert at.main.markdown[1].value.endswith("Every column equals Spark's gold.")
        assert at.caption[0].value == f"A saved snapshot of {s['day']}, not the live warehouse."
    assert "Every column equals Spark's gold." in texts(at) and not at.warning or page == "matches"


CHAMPIONS = """
with s as (
    select champion_id, sum(games)::int as n, sum(wins)::int as w
    from marts.champion_patch_stats where {where} group by champion_id having sum(games) >= {least})
select champion_id, n, w, 100.0::float * w / n as rate,
    50 * (2 * w + {z2} - {z} * sqrt({z2} + 4.0::float * w * (n - w) / n)) / (n + {z2}) as low,
    50 * (2 * w + {z2} + {z} * sqrt({z2} + 4.0::float * w * (n - w) / n)) / (n + {z2}) as high
from s order by rate desc, n desc, champion_id
"""


def test_champions(case: tuple[Args, Draw]) -> None:
    db, draw = case
    at = draw("champions")
    in_sql = [r["patch_version"] for r in query(
        db, "select distinct s.patch_version, p.released_at from marts.champion_patch_stats as s "
            "left join marts.dim_patch as p using (patch_version) "
            "order by p.released_at desc nulls last, 1")]
    assert at.selectbox(key="patch").options == ["All patches", *in_sql]
    [most] = query(db, "select max(games)::int as n from marts.champion_patch_stats")
    seen = 0
    for patch in at.selectbox(key="patch").options:
        for least in (1, most["n"] // 2 + 1, most["n"] * 100):
            at.selectbox(key="patch").set_value(patch)
            at.number_input(key="least_games").set_value(least).run()
            where = "true" if patch == "All patches" else f"patch_version = '{patch}'"
            want = query(db, CHAMPIONS.format(where=where, least=least, z=Z95, z2=Z95 * Z95))
            if not want:
                assert not at.dataframe and at.info[0].value.startswith("No champion")
                continue
            got = at.dataframe[0].value
            assert list(got["Champion"]) == [r["champion_id"] for r in want]
            assert list(got["Games"]) == [r["n"] for r in want]
            assert list(got["Wins"]) == [r["w"] for r in want]
            for column, name in (("Win rate", "rate"), ("Interval from", "low"),
                                 ("Interval to", "high")):
                assert list(got[column]) == pytest.approx([r[name] for r in want], abs=1e-6)
            holds = [r["low"] <= 50 <= r["high"] for r in want]
            assert list(got["Holds 50 %"]) == holds
            assert f"**{sum(holds)} of {len(want)}** intervals hold 50 %" in texts(at)
            drawn = next(d for d in chart_data(at) if d and "champion" in d[0])
            assert [(d["champion"], d["games"], d["wins"]) for d in drawn] == [
                (r["champion_id"], r["n"], r["w"]) for r in want]
            assert [100 * d["win_rate"] for d in drawn] == pytest.approx([r["rate"] for r in want])
            seen += len(want)
    assert seen >= 20
    assert "flips a coin" in texts(at) or at.info


PLAYERS = """
select team, player_id, champion_id, kills, deaths, items, gold_spent
from marts.fct_player_match where match_id = '{match}'
order by array_position(array['blue', 'red'], team), picked_at, champion_id
"""
KINDS = {"All matches": "true", "With a finding of the checks": "cardinality(x_checks) > 0",
         "With late events": "n_late > 0", "With replayed events": "n_replayed > 0"}


def test_the_list_of_matches(case: tuple[Args, Draw]) -> None:
    db, draw = case
    at = draw("matches")
    assert at.selectbox(key="kind").options == list(KINDS)
    for kind, where in KINDS.items():
        at.selectbox(key="kind").set_value(kind).run()
        want = query(db, "select match_id, to_char(start_time, 'YYYY-MM-DD HH24:MI') as at, "
                         f"region, patch_version from marts.fct_match where {where} "
                         "order by start_time desc nulls last, match_id desc")
        assert at.selectbox(key="match").options == [
            f"{m['at']} UTC, {said(m['region'])}, patch {said(m['patch_version'])}, "
            f"{m['match_id'][:8]}" for m in want] and want
        assert f"of {len(want):,})" in at.selectbox(key="match").label


def test_matches(case: tuple[Args, Draw], request: pytest.FixtureRequest) -> None:
    """The first and the last match, and every one that has something odd about it. A saved run also
    says why there are findings, with both numbers counted (D9.7)."""
    db, draw = case
    [n] = query(db, "select count(*)::int as every, (count(*) filter (where "
                    "cardinality(x_checks) > 0))::int as odd from marts.fct_match")
    why = ("No event was lost: the simulator damaged 0.5 % of them on purpose, the pipeline "
           "refused these and kept them as dead letters, and so their numbers are missing in "
           f"{n['odd']:,} of these {n['every']:,} matches.")
    saved = request.node.callspec.params["case"] == "snapshot"
    every = query(db, "select * from marts.fct_match order by start_time")
    odd = [m for m in every if m["x_checks"] or m["n_replayed"] or m["kills_without_player"]
           or m["winning_team"] is None]
    chosen = [every[0], every[-1], *odd[:12], *[m for m in every if m["n_late"]][:3]]
    checks = {x for m in chosen for x in m["x_checks"]}
    assert len(checks) >= 2 and len(chosen) >= 6
    at = draw("matches")
    for m in chosen:
        at.text_input(key="search").set_value(m["match_id"]).run()
        shown = metrics(at)
        s = m["duration_s"]
        assert (shown["Winner"], shown["Length (min:s)"]) == (
            said(m["winning_team"]), NOT_KNOWN if s is None else f"{s // 60}:{s % 60:02d}")
        assert (shown["Events"], shown["Late events"], shown["Replayed events"]) == (
            said(m["n_events"]), said(m["n_late"]), said(m["n_replayed"]))
        want = [{k: said(v) for k, v in p.items()}
                for p in query(db, PLAYERS.format(match=m["match_id"]))]
        got = at.dataframe[0].value
        assert got.values.tolist() == [list(p.values()) for p in want]
        assert list(got.columns) == ["Team", "Player", "Champion", "Kills", "Deaths", "Items",
                                     "Gold"]
        assert at.subheader[0].value == f"{len(want)} players"
        if m["x_checks"]:
            [warning] = at.warning
            assert warning.value == " ".join([
                *(X_CHECKS[x] for x in m["x_checks"]), "It counts for the win rates all the same."
                if m["complete"] else "It does not count for the win rates."])
            assert [x.value for x in at.main.markdown if "damaged" in x.value] == [why] * saved
        else:
            assert not at.warning and "found nothing wrong" in texts(at)
            assert "damaged" not in texts(at)
        for what in ("kills", "deaths", "purchases"):
            n = m[f"{what}_without_player"]
            assert (f"{n} {what}" in texts(at)) == (n > 0)


def test_a_player_nobody_knows_has_no_zeros(released: Args, show: Open) -> None:
    at = show("matches", released)
    at.text_input(key="search").set_value("m08").run()
    rows = at.dataframe[0].value.set_index("Player").loc["0"]
    rows = rows if isinstance(rows, pd.DataFrame) else rows.to_frame().T
    assert set(rows[["Kills", "Deaths", "Items", "Gold"]].values.ravel()) == {NOT_KNOWN}


def test_no_match_fits(released: Args, show: Open) -> None:
    at = show("matches", released)
    at.text_input(key="search").set_value("no such match").run()
    assert at.info[0].value == "No match fits." and not at.dataframe


def test_players(case: tuple[Args, Draw]) -> None:
    db, draw = case
    at = draw("players")
    assert "A flag is a hint, not a verdict." in texts(at)
    want = query(db, "select * from marts.player_flags "
                     "order by flagged desc, score desc, player_id")
    changes = query(db, "select *, to_char(changed_at, 'YYYY-MM-DD HH24:MI') || ' UTC' as at "
                        "from ops.flag_changes order by change_id desc")
    if not want:                                                 # the fixture lake
        assert "at least three" in at.info[0].value and "changed a flag yet" in at.info[1].value
        assert not changes and not at.dataframe
        return
    flagged = [p for p in want if p["flagged"]]
    assert flagged and len(flagged) < len(want)
    shown = metrics(at)
    assert (shown["Players with a flag"], shown["Players with a score"],
            shown["Limit of the score"]) == (str(len(flagged)), str(len(want)), "4")
    assert all(p["flagged"] == (p["score"] >= 4) for p in want)  # the shown limit is the used one
    for rows, only in ((flagged, True), (want, False)):
        at.toggle(key="only_flagged").set_value(only).run()
        got = at.dataframe[0].value
        assert list(got["Player"]) == [p["player_id"] for p in rows]
        assert list(got["Flag"]) == [p["flagged"] for p in rows]
        assert list(got["Score"]) == [p["score"] for p in rows]
        assert set(got["Limit"]) == {4}
        assert list(got["Matches"]) == [p["n_matches"] for p in rows]
        assert list(got["Kills"]) == [p["kills"] for p in rows]
        assert list(got["Kills by chance"]) == [p["expected_kills"] for p in rows]
    steps = {r["step"]: r["n"] for r in query(
        db, "select floor(score / 0.5) * 0.5 as step, count(*) as n from marts.player_flags "
            "group by 1")}
    drawn = next(d for d in chart_data(at) if d and "players" in d[0])
    assert {d["from"]: d["players"] for d in drawn if d["players"]} == steps
    limits = [d for d in chart_data(at) if d and "at" in d[0]]              # its line and its word
    assert limits == [[{"at": 4.0, "text": "limit"}]] * 2

    def score(value: float | None) -> str:
        return NOT_KNOWN if value is None else f"{value:.2f}"
    assert {c["flagged"] for c in changes} == {True, False}
    assert at.dataframe[1].value.values.tolist() == [
        [c["at"], c["build_id"], c["player_id"], "came" if c["flagged"] else "went",
         score(c["score_before"]), score(c["score_after"]), said(c["matches_before"]),
         said(c["matches_after"])] for c in changes]
