"""Every link and path in the README and in docs/phases/ leads to something (Phase 10c, D10.9).

No network: a link to another site is only looked at for its form. Paths count from the repo's top,
also in docs/phases/, because the commands there are run from the top.
"""

from __future__ import annotations

import re
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
PAGES = [ROOT / "README.md", *sorted((ROOT / "docs/phases").glob("*.md"))]
LINK = re.compile(r"\]\(([^)\s]+)\)|<(?:img|a)\b[^>]*?\b(?:src|href)=\"([^\"]+)\"")
# What a command makes: not in the repo, or only on the machine where it ran.
MADE = ("data/", "manifests/", "warehouse/dbt/target/", ".venv")
# The file of Phase 1. Phase 2 gave it another name, and the text says so.
OLD = {"streaming/raw_to_parquet.py"}


def in_the_repo() -> set[str]:
    out = subprocess.run(["git", "ls-files", "--cached", "--others", "--exclude-standard"],
                         cwd=ROOT, capture_output=True, text=True, check=True).stdout.split("\n")
    files = {f for f in out if f}
    return files | {str(p) for f in files for p in Path(f).parents}


THERE = in_the_repo()
TOP = sorted({p.split("/")[0] for p in THERE if "/" in p})
# A path: it begins with a folder of this repo. The end of a sentence does not belong to it.
PATH = re.compile(rf"(?<![\w./:<-])((?:{'|'.join(map(re.escape, TOP))})/[\w./*<>{{}}-]*)")


def anchors(page: Path) -> set[str]:
    """The names that GitHub gives to a page's headings."""
    heads = re.findall(r"^#+ (.+)$", page.read_text(encoding="utf-8"), re.M)
    return {re.sub(r"[^\w\- ]", "", h.lower()).strip().replace(" ", "-") for h in heads}


def bad_links(page: Path) -> list[str]:
    bad = []
    for match in LINK.finditer(page.read_text(encoding="utf-8")):
        target = match[1] or match[2]
        if re.match(r"https?://", target):
            if not re.fullmatch(r"https?://[\w.-]+\.\w+(:\d+)?(/\S*)?", target):
                bad.append(target)
            continue
        file, _, anchor = target.partition("#")
        goal = (page.parent / file).resolve() if file else page
        name = goal.relative_to(ROOT).as_posix() if goal.is_relative_to(ROOT) else None
        if name not in THERE or (anchor and anchor not in anchors(goal)):
            bad.append(target)
    return bad


def bad_paths(page: Path) -> list[str]:
    bad = []
    for found in PATH.findall(re.sub(r"\]\([^)]*\)|https?://\S+", "]", page.read_text("utf-8"))):
        path = found.rstrip("./")
        if path in THERE or path in OLD or found.startswith(MADE):
            continue
        if "*" in path and any(Path(p).match(path) for p in THERE):
            continue
        bad.append(found)
    return bad


@pytest.mark.parametrize("page", PAGES, ids=lambda p: p.relative_to(ROOT).as_posix())
def test_every_link_and_every_path_leads_somewhere(page: Path) -> None:
    assert bad_links(page) == [] and bad_paths(page) == []


def test_every_phase_has_a_page_and_the_index_names_it() -> None:
    names = {p.name for p in PAGES[1:]} - {"README.md"}
    assert names == {f"phase-{n}.md" for n in ("1", "2", "3", "4", "5", "6", "6b", "7", "8", "9",
                                              "10b")}
    index = (ROOT / "docs/phases/README.md").read_text(encoding="utf-8")
    assert {n for n in names if f"]({n})" in index} == names


def test_the_check_can_fail(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    page = ROOT / "docs/phases/never-written.md"
    text = ("[a](../DECISIONS.md) [b](../NOTHING.md) [c](https://x) [d](#no-such-heading)\n"
            "Run `streaming/silver.py`, not `streaming/nothing.py`. See docs/WHAT_BROKE.md.\n"
            "`docs/evidence/phase*/README.md`, `docs/nothing*/x`, `data/lake`\n# A heading, 1\n")
    real = Path.read_text
    monkeypatch.setattr(Path, "read_text",
                        lambda self, *a, **k: text if self == page else real(self, *a, **k))
    assert bad_links(page) == ["../NOTHING.md", "https://x", "#no-such-heading"]
    assert bad_paths(page) == ["streaming/nothing.py", "docs/nothing*/x"]
    assert anchors(page) == {"a-heading-1"}
