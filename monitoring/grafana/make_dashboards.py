"""Writes the four dashboards: python monitoring/grafana/make_dashboards.py

Grafana's own files are long and say everything ten times. So the panels stand here, short, and the
files in dashboards/ are made from them. A unit test fails if somebody changed only one of the two,
and if a panel asks for a number that nothing gives. QUESTIONS holds every panel's question again,
in the form of rules that nobody loads: `make test-alerts` lets Prometheus' own tool read them.

Colours: one per thing, the same on every dashboard, from a palette that was checked for colour-
blind readers on a dark background. Green, yellow and red are for states only, always with a word.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

HERE = Path(__file__).parent / "dashboards"
QUESTIONS = Path(__file__).parents[1] / "prometheus/panels.yml"
BLUE, ORANGE, AQUA, YELLOW = "#338ced", "#e76624", "#00a888", "#d28e05"
GOOD, WARN, BAD, GREY = "#0aac23", "#fbb315", "#dc3c3d", "#9c9c9c"
COLOR = {"bronze": BLUE, "silver": ORANGE, "on time": BLUE, "late": ORANGE, "refused": YELLOW,
         "seen before": AQUA, "lake": BLUE, "released": ORANGE, "used": BLUE, "limit": GREY}

Panel = dict[str, Any]
States = dict[int, tuple[str, str]]
#   up + 2 * expected
SHOULD: States = {0: ("Stopped", GREY), 1: ("Runs", GOOD), 2: ("DOWN", BAD), 3: ("Runs", GOOD)}


def should(what: str) -> str:
    return f'valkyrie_up{{what="{what}"}} + on (what) 2 * valkyrie_expected{{what="{what}"}}'


def panel(kind: str, title: str, about: str, width: int, height: int,
          *asks: tuple[str, str], unit: str = "none", **more: Any) -> Panel:
    """`asks`: (question to Prometheus, name of the series)."""
    now = more.pop("now", kind in ("stat", "bargauge", "table"))
    targets = [{"refId": chr(65 + i), "expr": q, "legendFormat": name or "__auto",
                "instant": now, "range": not now, "format": "table" if kind == "table" else
                "time_series"} for i, (q, name) in enumerate(asks)]
    overrides = [{"matcher": {"id": "byName", "options": name}, "properties": [
        {"id": "color", "value": {"mode": "fixed", "fixedColor": COLOR[name]}}]}
        for _, name in asks if name in COLOR]
    overrides += more.pop("overrides", [])
    return {"type": kind, "title": title, "description": about, "targets": targets,
            "datasource": {"type": "prometheus", "uid": "prometheus"},
            "size": (width, height), "options": more.pop("options", {}),
            "fieldConfig": {"defaults": {"unit": unit, **more.pop("defaults", {})},
                            "overrides": overrides}, **more}


def state(title: str, about: str, ask: str, states: States, width: int = 6) -> Panel:
    """A word on a colour, never a colour alone."""
    words = {str(v): {"text": t, "color": c, "index": i} for i, (v, (t, c)) in
             enumerate(states.items())}
    return panel("stat", title, about, width, 4, (ask, ""), defaults={
        "mappings": [{"type": "value", "options": words}], "noValue": "not known",
        "color": {"mode": "thresholds"}, "thresholds": steps()},
        options={"colorMode": "background_solid", "graphMode": "none", "textMode": "value",
                 "reduceOptions": {"calcs": ["lastNotNull"]}})


def steps(*limits: tuple[float, str], first: str = GREY) -> dict[str, Any]:
    return {"mode": "absolute", "steps": [{"color": first, "value": None}]
            + [{"color": c, "value": v} for v, c in limits]}


def number(title: str, about: str, ask: str, unit: str = "none", width: int = 6,
           thresholds: dict[str, Any] | None = None, **defaults: Any) -> Panel:
    return panel("stat", title, about, width, 4, (ask, ""), unit=unit, defaults={
        "noValue": "no number", "color": {"mode": "thresholds"},
        "thresholds": thresholds or steps(first="text"), **defaults},
        options={"colorMode": "value", "graphMode": "none",
                 "reduceOptions": {"calcs": ["lastNotNull"]}})


def lines(title: str, about: str, *asks: tuple[str, str], unit: str = "none", width: int = 12,
          limit: float | None = None, height: int = 8, **custom: Any) -> Panel:
    """`limit`: the promise, as a dashed line."""
    style = {"lineWidth": 2, "fillOpacity": 0, "showPoints": "never", "spanNulls": False, **custom}
    defaults: dict[str, Any] = {"min": 0, "custom": style}
    if len(asks) == 1:
        defaults["color"] = {"mode": "fixed", "fixedColor": BLUE}
    if limit is not None:
        defaults["thresholds"] = steps((limit, BAD), first="transparent")
        style["thresholdsStyle"] = {"mode": "dashed"}
    return panel("timeseries", title, about, width, height, *asks, unit=unit, defaults=defaults,
                 options={"legend": {"showLegend": len(asks) > 1, "displayMode": "list",
                                     "placement": "bottom"},
                          "tooltip": {"mode": "multi", "sort": "desc"}})


def bars(title: str, about: str, ask: str, name: str, unit: str = "none", width: int = 12,
         **defaults: Any) -> Panel:
    """One bar per row with its number: one colour, the names tell them apart."""
    return panel("bargauge", title, about, width, 8, (ask, name), unit=unit, defaults={
        "min": 0, "color": {"mode": "fixed", "fixedColor": BLUE}, **defaults},
        options={"orientation": "horizontal", "displayMode": "basic", "showUnfilled": True,
                 "valueMode": "text", "reduceOptions": {"calcs": ["lastNotNull"]}})


JOB = 'name="valkyrie-spark"'
FIRING = 'max by (alertname) (ALERTS{alertstate="firing"})'
# A row of its own while nothing fires. Without it Grafana shows an error message.
NOTHING = 'label_replace(vector(0), "alertname", "none", "", "")'


def promise(kept: float) -> dict[str, Any]:
    """Grey without a number: the job or Postgres was stopped all the time, and that is no miss."""
    return steps((0, BAD), (kept, GOOD))


OVERVIEW = [
    state("Streaming job", "Stopped: somebody ran make spark-stop. DOWN: it ended by itself.",
          should("job"), SHOULD),
    state("Kafka", "Does the broker say how many messages it has?",
          'valkyrie_source_up{source="kafka"}', {0: ("SILENT", BAD), 1: ("Answers", GOOD)}),
    state("Warehouse", "Stopped is normal: verify runs without it.", should("postgres"), SHOULD),
    state("Airflow", "Runs: its page says healthy for all three parts.", should("airflow"), SHOULD),
    number("Fresh (promise 99 %)", "Share of the time in which no message waited over 120 s, while "
           "the job should run. A moment without a number counts as bad.",
           "avg_over_time(valkyrie:fresh[$__range])", "percentunit", 5,
           promise(0.99), decimals=2),
    number("Memory (promise 100 %)", "Share of the time in which the job used under 2.8 GiB.",
           "avg_over_time(valkyrie:job_memory_ok[$__range])", "percentunit", 5,
           promise(1), decimals=2),
    number("Released (promise 100 %)", "Share of the time in which no finished gold run waited "
           "over 30 minutes for its release.", "avg_over_time(valkyrie:released[$__range])",
           "percentunit", 5, promise(1), decimals=2),
    number("Refused (promise 0)", "On valid data the promise is 0. Here: in the time shown.",
           'increase(valkyrie_rows_total{outcome="rejected"}[$__range])', width=4,
           thresholds=steps((0.5, WARN), first=GOOD), decimals=0),
    state("Last make verify", "Only make verify can say this: every id exactly once. "
          "Prometheus shows its last word and does not replace it.", "valkyrie_verify_passed",
          {0: ("FAILED", BAD), 1: ("Passed", GOOD)}, 5),
    lines("How long the oldest message waits", "Until silver has read it. Dashed: the promise, "
          "120 s. Up to 15 s too low, and it starts again with the exporter.",
          ("valkyrie_oldest_waiting_seconds", "waits"), unit="s", limit=120),
    panel("state-timeline", "Alerts", "Which alert fired when.", 12, 8,
          (f"{FIRING} or on () {NOTHING}", "{{alertname}}"), defaults={
              "mappings": [{"type": "value", "options": {"0": {"text": "quiet", "color": GOOD},
                                                         "1": {"text": "fires", "color": BAD}}}],
              "color": {"mode": "thresholds"}, "thresholds": steps(), "noValue": "no alert"},
          options={"showValue": "always", "legend": {"showLegend": False}}),
    number("Age of that verify", "A verdict says nothing about what came later.",
           "valkyrie_verify_age_seconds", "s", 6),
    number("Messages in Kafka", "", "sum(valkyrie_kafka_end_offset)", "locale", 6),
    number("Events in silver and late", "Each accepted event once.",
           'sum(valkyrie_table_rows{table=~"silver|late"})', "locale", 6),
    number("Open dead letters", "Refused, and no replay has settled them.",
           "valkyrie_dlq_open_rows", "locale", 6),
]
OUTCOMES = {"on_time": "on time", "late": "late", "rejected": "refused",
            "seen_before": "seen before"}
PIPELINE = [
    lines("Messages that bronze has not read", "", ("valkyrie_bronze_lag_messages", "messages")),
    lines("Commits of bronze that silver has not read", "", ("valkyrie_silver_lag_versions",
                                                             "commits"), decimals=0),
    lines("Seconds per batch", "The last finished batch. A new one starts every 10 s, or when the "
          "one before is done.", *((f'valkyrie_batch_seconds{{query="{q}"}}', q)
                                   for q in ("bronze", "silver")), unit="s"),
    lines("Rows per 5 minutes, by what became of them", "Seen before: a copy of a known event.",
          *((f'increase(valkyrie_rows_total{{outcome="{o}"}}[5m])', name)
            for o, name in OUTCOMES.items()),
          drawStyle="bars", fillOpacity=80, lineWidth=0, stacking={"mode": "normal"}),
    bars("Why messages were refused", "Since the beginning, by the first reason.",
         "sort_desc(valkyrie_rejected_total)", "{{reason}}"),
    bars("Not read by bronze, per partition", "One long bar: one partition is stuck.",
         "valkyrie_kafka_end_offset - on (partition) valkyrie_bronze_offset",
         "partition {{partition}}"),
    number("Starts of the job", "That this exporter has seen.",
           "increase(valkyrie_job_run_changes_total[$__range])", decimals=0),
    state("Topic", "The job's offsets are worth nothing in a topic that was made again (D4.9).",
          "valkyrie_topic_id_match", {0: ("ANOTHER ONE", BAD), 1: ("The same", GOOD)}),
    number("Oldest lease", "Somebody writes, or has died while writing.",
           "max(valkyrie_lease_age_seconds)", "s", noValue="none"),
    number("Age of gold", "Since its newest run was finished.", "valkyrie_gold_age_seconds", "s"),
]
RESOURCES = [
    lines("Memory of the job", "As docker stats counts it. Dashed: the promise, 2.8 GiB.",
          (f'valkyrie_container_memory_bytes{{{JOB},kind="used"}}', "used"),
          (f'valkyrie_container_memory_bytes{{{JOB},kind="limit"}}', "limit"), unit="bytes",
          limit=2.8 * 1024**3),
    lines("Memory of everything together", "All containers and Airflow. WSL has 10.7 GiB.",
          ('sum(valkyrie_container_memory_bytes{kind="used"}) + '
           "(valkyrie_airflow_memory_bytes or on () vector(0))", "used"),
          ('sum(valkyrie_container_memory_bytes{kind="limit"})', "limit"), unit="bytes"),
    bars("How full each container is", "Used memory, of its own limit.",
         'sort_desc(valkyrie_container_memory_bytes{kind="used"} / ignoring (kind) '
         'valkyrie_container_memory_bytes{kind="limit"})', "{{name}}", "percentunit", max=1),
    lines("The job's heap, at its highest", "Spark's own number since its start, only while it "
          "runs. The heap may take 1.5 GiB.",
          ("max(metrics_executor_JVMHeapMemory_bytes)", "heap"), unit="bytes"),
    number("Free on C:", "The lake lies there too. An alert comes under 10 GiB.",
           'valkyrie_disk_free_bytes{disk="c"}', "bytes",
           thresholds=steps((10 * 1024**3, GOOD), first=BAD), decimals=1),
    number("Ended for its memory", "Containers that the kernel killed, and that are still there.",
           "sum(valkyrie_container_oom_killed)", thresholds=steps((1, BAD), first=GOOD)),
    number("Seconds per scrape", "How long the exporter needs for one answer.",
           "valkyrie_scrape_seconds", "s", decimals=2),
    number("Silent sources", "Sources of the exporter that give no numbers now. The warehouse is "
           "one of them while it is stopped.", "count(valkyrie_source_up == 0) or on () vector(0)"),
]
WAREHOUSE = [
    state("The marts", "Not released: a build is at work, or one has failed. Do not trust them.",
          "valkyrie_warehouse_released", {0: ("NOT RELEASED", WARN), 1: ("Released", GOOD)}),
    *(state(f"Airflow: {part}", "Its own page's word.",
            f'valkyrie_airflow_healthy{{part="{part}"}} + on () 2 * '
            'valkyrie_expected{what="airflow"}', SHOULD)
      for part in ("scheduler", "dag-processor", "api-server")),
    lines("How long a gold run waits for its release", "Dashed: the promise, 30 minutes.",
          ("valkyrie_warehouse_unreleased_seconds", "waits"), unit="s", limit=1800),
    lines("Newest gold run", "The two lines meet when it is released.",
          ('valkyrie_gold_run_id{where="lake"}', "lake"),
          ('valkyrie_gold_run_id{where="released"}', "released"), lineInterpolation="stepAfter"),
    bars("Seconds of dbt's last 20 builds", "The slowest build first.",
         "sort_desc(valkyrie_build_seconds)", "build {{build}}", "s"),
    lines("Memory of Airflow", "With all its steps. Its limit is 1.5 GiB.",
          ("valkyrie_airflow_memory_bytes", "used"), unit="bytes"),
    number("Players with a flag", "A flag is a hint, no proof. No player is named here (D6b.5).",
           "valkyrie_warehouse_flagged_players"),
    number("Flags that came or went", "In all releases.", "valkyrie_warehouse_flag_changes_total"),
    number("Newest build", "", "valkyrie_warehouse_build_id"),
    number("Starts by systemd", "Of Airflow's parts, after one had ended.",
           "sum(valkyrie_airflow_restarts_total)"),
]
ALL = {"overview": ("1 Overview", OVERVIEW), "pipeline": ("2 Pipeline", PIPELINE),
       "resources": ("3 Resources", RESOURCES), "warehouse": ("4 Warehouse", WAREHOUSE)}


def dashboard(name: str) -> dict[str, Any]:
    title, panels = ALL[name]
    out, x, y, tallest = [], 0, 0, 0
    for i, p in enumerate(panels, 1):
        width, height = p["size"]
        if x + width > 24:
            x, y, tallest = 0, y + tallest, 0
        out.append({"id": i, **{k: v for k, v in p.items() if k != "size"},
                    "gridPos": {"x": x, "y": y, "w": width, "h": height}})
        x, tallest = x + width, max(tallest, height)
    return {"uid": f"valkyrie-{name}", "title": f"VALKYRIE {title}", "editable": False,
            "schemaVersion": 41, "tags": ["valkyrie"], "timezone": "browser", "refresh": "15s",
            "time": {"from": "now-1h", "to": "now"}, "panels": out,
            "links": [{"type": "dashboards", "tags": ["valkyrie"], "asDropdown": False,
                       "title": "", "includeVars": False, "keepTime": True}]}


def text(name: str) -> str:
    return json.dumps(dashboard(name), indent=1) + "\n"


def questions() -> str:
    """Every panel's question as a rule, so that promtool can read it. $__range is Grafana's."""
    out = ["# Made by monitoring/grafana/make_dashboards.py. Only for `promtool check rules`.",
           "groups:"]
    for name in ALL:
        out += [f"  - name: {name}", "    rules:"]
        for p in dashboard(name)["panels"]:
            for t in p["targets"]:
                expr = json.dumps(t["expr"].replace("$__range", "1h"))
                out += [f"      - record: panel_{name}_{p['id']}_{t['refId']}",
                        f"        expr: {expr}"]
    return "\n".join(out) + "\n"


if __name__ == "__main__":
    QUESTIONS.write_text(questions(), encoding="utf-8")
    for each in ALL:
        (HERE / f"{each}.json").write_text(text(each), encoding="utf-8")
