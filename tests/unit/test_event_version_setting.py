"""Which event version is sent and which quality rules judge it: one pair in .env, and the tests
that need the old pair get it by themselves (D5.8). make only prints here, it starts nothing."""

from __future__ import annotations

import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

ROOT = Path(__file__).resolve().parents[2]
OLD_RULES = ("smoke-bad", "smoke-replay", "smoke-gold", "smoke-faults")


def make_values(folder: Path, target: str, **env: str) -> dict[str, str]:
    """What make gives to the commands of a target: its own value, else the one for all."""
    clean = {k: v for k, v in os.environ.items()
             if k not in ("SIM_EVENT_SCHEMA", "QUALITY_RULES_VERSION", "MAKEFLAGS")}
    out = subprocess.run(["make", "-npq", "-f", str(ROOT / "Makefile"), "help"], cwd=folder,
                         env={**clean, **env}, capture_output=True, text=True, check=False).stdout
    found = dict(re.findall(r"^(SIM_EVENT_SCHEMA|QUALITY_RULES_VERSION) :?= ?(.*)$", out, re.M))
    block = re.search(rf"^{target}:.*?(?=^\S+:|\Z)", out, re.M | re.S)
    own = re.findall(rf"^{target}: (SIM_EVENT_SCHEMA|QUALITY_RULES_VERSION) := (.*)$", out, re.M)
    own += re.findall(r"^# (SIM_EVENT_SCHEMA|QUALITY_RULES_VERSION) := (.*)$",
                      block[0] if block else "", re.M)
    return {**env, **found, **dict(own)}


@pytest.fixture
def folder(tmp_path: Path) -> Path:
    shutil.copy(ROOT / ".env.example", tmp_path / ".env")
    return tmp_path


def test_a_new_clone_sends_version_2_and_has_the_rules_for_it(folder: Path) -> None:
    text = (folder / ".env").read_text()
    assert "\nQUALITY_RULES_VERSION=3\n" in text and "\nSIM_EVENT_SCHEMA=2\n" in text
    for target in ("smoke", "sim-tiny", "demo"):
        assert make_values(folder, target)["SIM_EVENT_SCHEMA"] == "2"


def test_a_value_in_front_of_make_wins(folder: Path) -> None:
    assert make_values(folder, "smoke", SIM_EVENT_SCHEMA="1")["SIM_EVENT_SCHEMA"] == "1"


def test_without_the_line_the_simulator_decides(tmp_path: Path) -> None:
    (tmp_path / ".env").write_text("TOPIC_NAME=game-events\n")
    assert make_values(tmp_path, "smoke")["SIM_EVENT_SCHEMA"] == ""       # empty = not set


@pytest.mark.parametrize("target", OLD_RULES)
def test_tests_that_need_the_old_rules_get_the_old_pair(folder: Path, target: str) -> None:
    got = make_values(folder, target, QUALITY_RULES_VERSION="3")
    assert (got["QUALITY_RULES_VERSION"], got["SIM_EVENT_SCHEMA"]) == ("1", "1")


@pytest.mark.parametrize("target", ["smoke-avro", "chaos"])
def test_tests_that_choose_the_version_per_run_start_from_1(folder: Path, target: str) -> None:
    got = make_values(folder, target, QUALITY_RULES_VERSION="3")
    assert (got["QUALITY_RULES_VERSION"], got["SIM_EVENT_SCHEMA"]) == ("3", "1")


def test_the_containers_get_the_same_two_settings() -> None:
    text = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    assert "SIM_EVENT_SCHEMA: ${SIM_EVENT_SCHEMA:-}" in text
    assert "QUALITY_RULES_VERSION: ${QUALITY_RULES_VERSION:-1}" in text


# --- a topic with JSON only (D5.4) ----------------------------------------------------------------

@pytest.mark.parametrize(("env", "address"), [
    ({}, "not set"), ({"SIM_MESSAGE_FORMAT": "avro"}, "not set"),
    ({"SIM_MESSAGE_FORMAT": "json"}, ""),
])
def test_with_json_only_the_job_gets_no_registry(folder: Path, env: dict[str, str],
                                                 address: str) -> None:
    """The job refuses to start when it has an address, no schema and no answer. So `make ...
    SIM_MESSAGE_FORMAT=json` must give it no address; "not set" leaves the one in Compose."""
    clean = {k: v for k, v in os.environ.items()
             if k not in ("SIM_MESSAGE_FORMAT", "SPARK_REGISTRY_URL", "MAKEFLAGS")}
    probe = "probe: ; @echo \"[$${SPARK_REGISTRY_URL-not set}]\""
    make = ["make", "--no-print-directory", "-f", str(ROOT / "Makefile"), "--eval", probe, "probe"]
    for command, more in ((make, env), ([*make, *(f"{k}={v}" for k, v in env.items())], {})):
        out = subprocess.run(command, cwd=folder, env={**clean, **more}, capture_output=True,
                             text=True, check=True).stdout
        assert out.strip() == f"[{address}]"
    # One dash: an empty value counts. With ":-" Compose would put the address back.
    compose = (ROOT / "docker-compose.yml").read_text(encoding="utf-8")
    assert "SCHEMA_REGISTRY_URL: ${SPARK_REGISTRY_URL-http://schema-registry:8081}\n" in compose
