"""`make airflow-up` without Airflow, systemd or Postgres (Phase 7, D7.1): its settings, its
secrets, and what it tells systemd. The real thing is started by hand, see D7.1."""

from __future__ import annotations

import io
import json
import os
import subprocess
from pathlib import Path
from typing import Any

import pytest

from airflow import service
from warehouse.config import WarehouseConfig

CFG = WarehouseConfig(password="the-warehouse's-own")


@pytest.fixture
def home(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    folder = tmp_path / "airflow home"
    monkeypatch.setenv("VALKYRIE_AIRFLOW_HOME", str(folder))
    for name in ("VALKYRIE_AIRFLOW_PORT", "VALKYRIE_AIRFLOW_MEMORY", "VALKYRIE_LAKE",
                 "WAREHOUSE_DB"):
        monkeypatch.delenv(name, raising=False)
    return folder


def mode(path: Path) -> int:
    return path.stat().st_mode & 0o777


def test_the_settings_that_must_not_get_lost(home: Path) -> None:
    s = service.settings("pw", CFG)
    assert s["AIRFLOW__API__HOST"] == "127.0.0.1"                       # nobody else in the network
    assert s["AIRFLOW__USAGE_DATA_COLLECTION__ENABLED"] == "False"      # tells nobody about us
    assert s["AIRFLOW__CORE__LOAD_EXAMPLES"] == "False"
    assert s["AIRFLOW__CORE__PARALLELISM"] == "2"
    # Three processes with at most 5 connections: 15 of the 40 that Postgres allows.
    assert int(s["AIRFLOW__DATABASE__SQL_ALCHEMY_POOL_SIZE"]) \
        + int(s["AIRFLOW__DATABASE__SQL_ALCHEMY_MAX_OVERFLOW"]) == 5
    assert s["AIRFLOW__DATABASE__SQL_ALCHEMY_CONN"] == \
        "postgresql+psycopg2://airflow:pw@127.0.0.1:5433/airflow"


def test_secrets_are_made_once_and_only_the_owner_reads_them(home: Path) -> None:
    first = service.write_env_file(CFG)
    path = home / "airflow.env"
    assert (mode(home), mode(path)) == (0o700, 0o600)
    secrets = [first[k] for k in ("AIRFLOW__CORE__FERNET_KEY", "AIRFLOW__API_AUTH__JWT_SECRET",
                                  "AIRFLOW__API__SECRET_KEY", "VALKYRIE_AIRFLOW_DB_PASSWORD")]
    assert len(set(secrets)) == 4 and min(map(len, secrets)) >= 32
    assert service.write_env_file(CFG) == first
    assert dict(line.split("=", 1) for line in path.read_text().splitlines()) == first
    assert CFG.password not in path.read_text()                         # Airflow gets its own login


def test_the_pages_password_is_made_before_airflow_would_print_one(home: Path) -> None:
    service.write_env_file(CFG)
    service.write_page_password()
    path = home / "simple_auth_manager_passwords.json.generated"
    first = json.loads(path.read_text())
    assert mode(path) == 0o600 and list(first) == ["admin"] and len(first["admin"]) >= 20
    service.write_page_password()
    assert json.loads(path.read_text()) == first


class Laptop:
    """Notes every command instead of running it."""

    def __init__(self, active: tuple[str, ...] = ()) -> None:
        self.commands: list[list[str]] = []
        self.active = active

    def __call__(self, command: list[str], **_: Any) -> subprocess.CompletedProcess[str]:
        self.commands.append(command)
        out = ""
        if "is-system-running" in command:
            out = "running"
        if "is-active" in command:
            out = "active" if command[-1] in self.active else "inactive"
        return subprocess.CompletedProcess(command, 0, out, "")


def go_up(laptop: Laptop, home: Path, monkeypatch: pytest.MonkeyPatch) -> list[list[str]]:
    monkeypatch.setattr(service.subprocess, "run", laptop)
    monkeypatch.setattr(service, "AIRFLOW", Path("/bin/true"))
    monkeypatch.setattr(service, "prepare_database", lambda *_: None)
    monkeypatch.setattr(service, "wait_until_healthy", lambda: None)
    monkeypatch.setattr(service.WarehouseConfig, "load", lambda: CFG)
    assert service.main(["up"]) == 0
    return [c for c in laptop.commands if c[0] == "systemd-run"]


def test_three_services_in_one_limited_slice_and_no_secret_on_a_command_line(
        home: Path, monkeypatch: pytest.MonkeyPatch, capsys: pytest.CaptureFixture[str]) -> None:
    laptop = Laptop()
    started = go_up(laptop, home, monkeypatch)
    limits = next(c for c in laptop.commands if "set-property" in c)
    assert limits[-3:] == ["valkyrie-airflow.slice", "MemoryMax=1536M", "MemorySwapMax=0"]
    assert [c[-1] for c in started] == ["scheduler", "dag-processor", "api-server"]
    for c in started:
        assert {"--user", "--slice=valkyrie-airflow.slice", "Restart=always", "OOMPolicy=continue",
                "TimeoutStopSec=15",
                f"EnvironmentFile={home / 'airflow.env'}"} <= set(c)
    # The limit stands before the first service starts.
    assert laptop.commands.index(limits) < laptop.commands.index(started[0])
    env = service.write_env_file(CFG)
    page = json.loads(service.page_password_file().read_text())["admin"]
    hidden = [CFG.password, page, *(v for k, v in env.items() if "KEY" in k or "SECRET" in k
                                    or "PASSWORD" in k or "CONN" in k)]
    said = " ".join(" ".join(c) for c in laptop.commands) + capsys.readouterr().out
    assert len(hidden) == 7 and [h for h in hidden if h in said] == []


def test_up_leaves_a_running_service_alone(home: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    laptop = Laptop(active=("valkyrie-airflow-scheduler.service",
                            "valkyrie-airflow-api-server.service"))
    assert [c[-1] for c in go_up(laptop, home, monkeypatch)] == ["dag-processor"]


def test_up_waits_for_the_scheduler_and_not_only_for_the_page(home: Path,
                                                               monkeypatch: pytest.MonkeyPatch
                                                               ) -> None:
    health = {"metadatabase": {"status": "healthy"}, "scheduler": {"status": None},
              "dag_processor": {"status": "healthy"}}
    monkeypatch.setattr(service.urllib.request, "urlopen",
                        lambda *_, **__: io.BytesIO(json.dumps(health).encode()))
    with pytest.raises(RuntimeError, match="'scheduler': None") as said:
        service.wait_until_healthy(0.5)
    # It gave up waiting, but the services did not: Restart=always. And how to end that.
    assert "again every 5 s" in str(said.value) and "make airflow-stop" in str(said.value)
    health["scheduler"]["status"] = "healthy"
    service.wait_until_healthy(0.5)


def test_stop_does_not_say_stopped_while_a_service_runs(monkeypatch: pytest.MonkeyPatch,
                                                        capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.setattr(service.subprocess, "run",
                        Laptop(active=("valkyrie-airflow-scheduler.service",)))
    assert service.main(["stop"]) == 1
    assert "still running: scheduler" in capsys.readouterr().err
    monkeypatch.setattr(service.subprocess, "run", Laptop())
    assert service.main(["stop"]) == 0


def test_without_an_installation_nothing_is_written(home: Path, monkeypatch: pytest.MonkeyPatch,
                                                    capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.setattr(service, "AIRFLOW", home / "nothing")
    assert service.main(["up"]) == 2
    assert "make venv-airflow" in capsys.readouterr().err and not os.path.exists(home)


def test_airflows_folder_never_hides_the_airflow_package() -> None:
    """Our folder has the same name. Without an __init__.py, Python prefers the installed one."""
    assert not (service.REPO / "airflow" / "__init__.py").exists()
