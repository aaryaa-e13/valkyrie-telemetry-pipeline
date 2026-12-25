"""docker/spark/fetch_jars.sh asks another server at each try (WHAT_BROKE, Phase 5). A small script
stands in for spark-submit; the real servers are asked when the image is built."""

from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

SCRIPT = Path(__file__).resolve().parents[2] / "docker/spark/fetch_jars.sh"
SERVERS = ["https://repo1.maven.org/maven2/", "https://repo.maven.apache.org/maven2/",
           "https://maven-central.storage-download.googleapis.com/maven2/"]
# Writes down who was asked and what lay in its Ivy folder; $WORKS has the jar, the others fail
# after they left half a download behind.
SPARK_SUBMIT = """#!/bin/bash
for a in "$@"; do case "$a" in spark.jars.ivy=*) ivy="${a#*=}";; esac; done
echo "$DEFAULT_ARTIFACT_REPOSITORY $(ls -A "$ivy" | wc -l)" >> "$ASKED"
mkdir -p "$ivy/jars" "$ivy/cache/org.x/tool/jars"
if [ "$DEFAULT_ARTIFACT_REPOSITORY" != "$WORKS" ]; then
  echo half > "$ivy/jars/org.x_broken-9.9.jar"; exit 1
fi
echo jar > "$ivy/jars/org.x_tool-1.0.jar"; echo jar > "$ivy/cache/org.x/tool/jars/tool-1.0.jar"
"""


def fetch(tmp_path: Path, works: str) -> tuple[subprocess.CompletedProcess[str], list[str], Path]:
    home = tmp_path / "pyspark"
    (home / "bin").mkdir(parents=True)
    (home / "jars").mkdir()
    (home / "__init__.py").touch()                     # `import pyspark` finds this folder
    submit = home / "bin/spark-submit"
    submit.write_text(SPARK_SUBMIT)
    submit.chmod(0o755)
    python = tmp_path / "bin/python"
    python.parent.mkdir()
    python.symlink_to(sys.executable)
    asked = tmp_path / "asked.txt"
    res = subprocess.run(
        ["bash", str(SCRIPT), "org.x:tool:1.0", "tool"], capture_output=True, text=True,
        check=False, env={**os.environ, "PATH": f"{python.parent}:{os.environ['PATH']}",
                          "PYTHONPATH": str(tmp_path), "JARS_LIST_DIR": str(tmp_path / "lists"),
                          "ASKED": str(asked), "WORKS": works, "TMPDIR": str(tmp_path)})
    return res, asked.read_text().splitlines(), home / "jars"


@pytest.mark.parametrize("n", [0, 1, 2])
def test_each_try_asks_the_next_server_with_an_empty_folder(tmp_path: Path, n: int) -> None:
    res, asked, jars = fetch(tmp_path, SERVERS[n])
    assert res.returncode == 0, res.stderr
    assert asked == [f"{s} 0" for s in SERVERS[:n + 1]]
    assert [f.name for f in jars.iterdir()] == ["tool-1.0.jar"]       # nothing of a failed try
    assert "  add   tool-1.0.jar org.x:tool:1.0" in (tmp_path / "lists/jars-tool.txt").read_text()


def test_no_server_has_it(tmp_path: Path) -> None:
    res, asked, jars = fetch(tmp_path, "nobody")
    assert res.returncode == 1 and "none of the 3 servers has all of org.x:tool:1.0" in res.stderr
    assert asked == [f"{s} 0" for s in SERVERS] and not list(jars.iterdir())
