"""Does a live run or a Spark test load a file that changed after the final gate? (D4.10)

Run from the repo's root:  python docs/evidence/phase4/after-gate/import_graph.py

Reads every import statement in the code (also those inside functions) and follows them from:
- live runs: EVERY Python file in e2e/, streaming/, simulator/, common/, bench/ and docker/;
- Spark tests: every file in tests/spark/ (pytest gets these files by name).
"Changed" = `git diff 3a5023d HEAD`, the gate's code commit. Exit 0 if no changed file is reached.
"""

from __future__ import annotations

import ast
import subprocess
import sys
from pathlib import Path

GATE = "3a5023d"
LIVE = ("e2e", "streaming", "simulator", "common", "bench", "docker")


def file_of(module: str) -> Path | None:
    """The repo's file for a module name; None for a library or a name that is no module."""
    base = Path(*module.split("."))
    return next((p for p in (base.with_suffix(".py"), base / "__init__.py") if p.is_file()), None)


def imports(path: Path) -> set[Path]:
    out: set[str] = set()
    for node in ast.walk(ast.parse(path.read_text(encoding="utf-8"))):
        if isinstance(node, ast.Import):
            out |= {a.name for a in node.names}
        elif isinstance(node, ast.ImportFrom):
            up = path.parent.parts[: len(path.parent.parts) - node.level + 1] if node.level else ()
            base = ".".join((*up, *([node.module] if node.module else [])))
            out |= {base} | {f"{base}.{a.name}" for a in node.names}
    parts = [m.split(".") for m in out]                # importing a.b.c also runs a and a.b
    every = {".".join(p[:n]) for p in parts for n in range(1, len(p) + 1)}
    return {f for m in every if (f := file_of(m))}


def reached(roots: list[Path]) -> set[Path]:
    seen, todo = set(roots), list(roots)
    while todo:
        new = imports(todo.pop()) - seen
        seen |= new
        todo += new
    return seen


def main() -> int:
    diff = subprocess.run(["git", "diff", "--name-only", GATE, "HEAD"], check=True,
                          capture_output=True, text=True).stdout.split()
    changed = {Path(p) for p in diff if not p.startswith("docs/evidence/")}
    print(f"changed since {GATE} (docs/evidence/ left out):", *sorted(changed), sep="\n  ")
    other = [p for p in diff if not (p.startswith(("docs/", "tests/")) or p == "README.md")]
    print("changed outside docs/, tests/ and README.md:", other or "none")
    hits = 0
    for name, roots in (("live runs", [p for d in LIVE for p in sorted(Path(d).rglob("*.py"))]),
                        ("Spark tests", sorted(Path("tests/spark").glob("*.py")))):
        files = reached(roots)
        found = sorted(files & changed)
        hits += len(found)
        print(f"{name}: {len(roots)} files to start from, {len(files)} reached; "
              f"changed files among them: {[str(p) for p in found] or 'none'}")
        print("  reached in tests/:", *sorted(p for p in files if p.parts[0] == "tests"
                                              and p.parts[1] != "spark") or ["none"])
    control = reached(sorted(Path("tests/chaos").glob("test_*.py"))) & changed
    print("control, from tests/chaos/ (these must be found):", *sorted(control))
    return 0 if not hits and not other and control else 1


if __name__ == "__main__":
    sys.exit(main())
