"""The Spark suite on GitHub repeats the image build, and nothing else (D10.4). The workflow's own
shell lines run here, as GitHub runs them (`bash -e`), with stand-ins for `make` and `sleep`."""

from __future__ import annotations

import os
import subprocess
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
STEPS = {s.get("name", ""): s for s in yaml.safe_load(
    (ROOT / ".github/workflows/spark.yml").read_text())["jobs"]["spark"]["steps"]}
BUILD, TESTS = "build the Spark image", "run this machine's share of the files"
# Notes each call. The call number N of `make <target>` ends with word N of the file <target>.
MAKE = """#!/bin/bash
echo "make $*" >> "$NOTES/calls"
n=$(grep -c "^make $1" "$NOTES/calls"); set -- $(cat "$NOTES/$1" 2>/dev/null); exit "${!n:-0}"
"""
SLEEP = '#!/bin/bash\necho "sleep $*" >> "$NOTES/calls"\n'


def run(step: str, notes: Path, **exits: str) -> tuple[int, list[str]]:
    """The step's exit code, and what it called."""
    for name, text in (("make", MAKE), ("sleep", SLEEP)):
        (notes / name).write_text(text)
        (notes / name).chmod(0o755)
    for target, codes in exits.items():
        (notes / target.replace("_", "-")).write_text(codes)
    done = subprocess.run(["bash", "-e", "-c", STEPS[step]["run"]], cwd=ROOT, check=False,
                          capture_output=True, timeout=30, env={
                              "PATH": f"{notes}:{os.environ['PATH']}", "NOTES": str(notes),
                              "INDEX": "0", "TOTAL": "11"})
    return done.returncode, (notes / "calls").read_text().splitlines()


@pytest.mark.parametrize(("codes", "green", "builds"), [
    ("0", True, 1), ("1 0", True, 2), ("2 1 0", True, 3), ("1 1 1", False, 3),
    ("1 1 1 0", False, 3)])
def test_the_image_build_gets_three_tries(tmp_path, codes, green, builds):
    code, calls = run(BUILD, tmp_path, spark_image=codes)
    assert (code == 0) == green
    wanted = ["make spark-image"] + ["sleep 30", "make spark-image"] * (builds - 1)
    assert calls == ["make dirs", *wanted]


@pytest.mark.parametrize("code", ["1", "2"])
def test_a_failed_test_is_never_repeated(tmp_path, code):
    """The second call would be green, so a repeat would hide the failure."""
    found, calls = run(TESTS, tmp_path, test_spark=f"{code} 0")
    assert found == int(code) and len(calls) == 1 and calls[0].startswith("make test-spark ")
    assert set(STEPS) == {"", BUILD, TESTS}                     # and no step added beside them
    assert not any("continue-on-error" in s for s in STEPS.values())
