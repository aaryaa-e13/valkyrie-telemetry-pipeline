"""The lineage graph on the page of Phase 6 is the real one (D6.7).

It is drawn by hand, as a Mermaid graph, so that GitHub shows it without a file to open. dbt's own
manifest.json says which model reads which. No database is needed: `dbt parse` only reads files."""

from __future__ import annotations

import json
import re
from pathlib import Path

from warehouse.dbt_run import ROOT, run_dbt

NOWHERE = {"host": "none", "port": 1, "user": "none", "dbname": "none", "password": "none"}
Edges = set[tuple[str, str]]


def edges_of_dbt(output: Path) -> Edges:
    r = run_dbt(["parse"], NOWHERE, load_id=1, output=output)
    assert r.returncode == 0, r.stdout[-2000:]
    manifest = json.loads((output / "target" / "manifest.json").read_text(encoding="utf-8"))
    nodes = {**manifest["nodes"], **manifest["sources"]}
    names = {key: f"{n['source_name']}.{n['name']}" if n["resource_type"] == "source"
             else n["name"] for key, n in nodes.items()}
    return {(names[parent], n["name"]) for n in nodes.values() if n["resource_type"] == "model"
            for parent in n["depends_on"]["nodes"]}


def edges_of_the_page(text: str) -> Edges:
    """Lines like `a[...] --> b` in the graph with the heading "Lineage". A label may stand behind
    a name once; `raw_events["raw.events"]` gives a name that Mermaid itself cannot write."""
    graph = text.split("### Lineage", 1)[1].split("```mermaid", 1)[1].split("```", 1)[0]
    labels = dict(re.findall(r'(\w+)\["([^"]+)"\]', graph))
    plain = re.sub(r'\["[^"]+"\]|\(\["[^"]+"\]\)', "", graph)
    pairs = re.findall(r"^\s*(\w+(?: & \w+)*) --> (\w+(?: & \w+)*)\s*$", plain, re.M)
    assert len(pairs) == graph.count("-->"), "a line of the graph is not understood"
    return {(labels.get(a, a), labels.get(b, b)) for left, right in pairs
            for a in left.split(" & ") for b in right.split(" & ")}


def test_the_drawn_lineage_graph_is_dbts(tmp_path: Path) -> None:
    text = (ROOT / "docs/phases/phase-6.md").read_text(encoding="utf-8")
    drawn, real = edges_of_the_page(text), edges_of_dbt(tmp_path)
    assert len(real) > 10
    assert (sorted(real - drawn), sorted(drawn - real)) == ([], []), "(missing, too many)"
