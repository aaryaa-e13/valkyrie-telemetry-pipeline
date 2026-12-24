"""Dashboards and alert rules (Phase 8, slices 8.2, 8.3): each number that they ask for exists."""

from __future__ import annotations

import json
import re
from pathlib import Path

import pytest
import yaml

from monitoring.exporter import collect, sources
from monitoring.grafana import make_dashboards as made

ROOT = Path(__file__).resolve().parents[2]
RULES = yaml.safe_load((ROOT / "monitoring/prometheus/rules.yml").read_text())["groups"]
NAME = re.compile(r"\b(?:valkyrie[_:]|metrics_executor_)\w+")
# From Spark's own page, /metrics/executors/prometheus (seen on the running job in slice 8.0).
SPARK = {"metrics_executor_JVMHeapMemory_bytes"}


def given() -> set[str]:
    """What the exporter gives, read from its code, and what the rules record."""
    code = "".join(Path(m.__file__ or "").read_text() for m in (sources, collect))
    names = {f"valkyrie_{n}" for n in re.findall(r'\bgauge\("(\w+)"', code)}
    names |= {f"valkyrie_{n}_total" for n in re.findall(r'\bcounter\("(\w+)"', code)}
    names |= {f"valkyrie_{n}" for n in sources.HOST_GAUGES}
    names |= {f"valkyrie_{n}_total" for n in sources.HOST_COUNTERS}
    return names | {r["record"] for g in RULES for r in g["rules"] if "record" in r}


def asked(text: str) -> set[str]:
    return set(NAME.findall(text))


def test_the_list_of_given_numbers_is_not_empty():
    assert len(given()) > 40 and "valkyrie_oldest_waiting_seconds" in given()


@pytest.mark.parametrize("name", made.ALL)
def test_every_panel_asks_for_a_number_that_exists(name):
    for p in made.dashboard(name)["panels"]:
        asks = [t["expr"] for t in p["targets"]]
        assert asks and all(asked(a) or "ALERTS" in a for a in asks), p["title"]
        assert set().union(*map(asked, asks)) <= given() | SPARK, p["title"]


def test_every_rule_asks_for_a_number_that_exists():
    for rule in (r for g in RULES for r in g["rules"]):
        assert asked(rule["expr"]) <= given(), rule.get("alert") or rule["record"]


@pytest.mark.parametrize("name", made.ALL)
def test_the_file_is_what_the_program_writes(name):
    """If this is red: python monitoring/grafana/make_dashboards.py"""
    file = ROOT / f"monitoring/grafana/dashboards/{name}.json"
    assert file.read_text() == made.text(name)


def test_promtool_reads_every_question_of_every_panel():
    """`make test-alerts` checks this file. A function that Prometheus does not know, or does not
    allow, is an empty panel: one was, and this test's older brothers did not see it."""
    assert made.QUESTIONS.read_text() == made.questions()
    rules = [r for g in yaml.safe_load(made.questions())["groups"] for r in g["rules"]]
    asks = [t["expr"] for n in made.ALL for p in made.dashboard(n)["panels"] for t in p["targets"]]
    assert len(rules) == len(asks) > 45


@pytest.mark.parametrize("name", made.ALL)
def test_panels_do_not_overlap_and_have_ids_of_their_own(name):
    panels = json.loads(made.text(name))["panels"]
    cells = [(x, y) for p in panels for g in [p["gridPos"]]
             for x in range(g["x"], g["x"] + g["w"]) for y in range(g["y"], g["y"] + g["h"])]
    assert len(cells) == len(set(cells)) and max(x for x, _ in cells) < 24
    assert len({p["id"] for p in panels}) == len(panels)


def test_every_alert_says_what_to_do_and_no_panel_names_a_player():
    for rule in (r for g in RULES for r in g["rules"] if "alert" in r):
        assert set(rule["annotations"]) == {"summary", "first", "why"}, rule["alert"]
        assert rule["labels"]["severity"] in ("page", "ticket")
    assert not any("player_id" in made.text(n) for n in made.ALL)


def test_every_alert_has_its_three_cases():
    tests = yaml.safe_load((ROOT / "monitoring/prometheus/rules_test.yml").read_text())["tests"]
    names = [t["name"].split(":")[0] for t in tests]
    for rule in (r["alert"] for g in RULES for r in g["rules"] if "alert" in r):
        assert [n for n in names if n in (f"{rule} fires", f"{rule} stays quiet",
                                          f"{rule} clears")] == [
            f"{rule} fires", f"{rule} stays quiet", f"{rule} clears"]
