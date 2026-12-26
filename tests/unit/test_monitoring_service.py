"""Starting and stopping the monitoring (Phase 8, 8.1): what needs neither Docker nor systemd."""

from __future__ import annotations

import re
import stat
from pathlib import Path

import pytest
import yaml

from monitoring import service

ROOT = Path(__file__).resolve().parents[2]
COMPOSE = yaml.safe_load((ROOT / "docker-compose.yml").read_text())["services"]
OURS = {n: s for n, s in COMPOSE.items()
        if set(s.get("profiles", [])) & {"monitoring", "grafana"}}


def test_password_is_made_once_and_only_its_owner_can_read_it(tmp_path, monkeypatch):
    monkeypatch.setenv("VALKYRIE_STATE", str(tmp_path))
    first = service.password()
    assert re.fullmatch(r"[0-9a-f]{48}", first) and service.password() == first
    file = tmp_path / "secrets" / "exporter_pg"
    assert stat.S_IMODE(file.stat().st_mode) == 0o600
    assert stat.S_IMODE(file.parent.stat().st_mode) == 0o700
    assert [f.name for f in file.parent.iterdir()] == ["exporter_pg"]


def test_the_commands_start_every_container_of_the_profile():
    assert set(service.SERVICES) == {n for n, s in OURS.items() if "monitoring" in s["profiles"]}
    assert set(OURS) == {*service.SERVICES, "grafana"}


def test_what_reads_its_settings_from_the_repo_is_made_new_at_every_start(tmp_path, monkeypatch):
    """After a change of branches the old container's folder is gone (D5.7). Its volume stays."""
    ours = {n for n in service.SERVICES for v in OURS[n].get("volumes", [])
            if isinstance(v, str) and v.startswith("./monitoring")}
    assert set(service.FROM_FOLDERS) == ours
    monkeypatch.setenv("VALKYRIE_STATE", str(tmp_path))
    monkeypatch.setattr(service, "login", lambda: None)
    monkeypatch.setattr(service, "systemctl", lambda *a: "active")
    calls: list[tuple[str, ...]] = []
    monkeypatch.setattr(service, "compose", lambda *a: calls.append(a))
    service.up()
    new = [c for c in calls if "--force-recreate" in c]
    assert len(new) == 1 and "--no-deps" in new[0] and ours <= set(new[0])
    assert {s for c in calls for s in c if s in service.SERVICES} == set(service.SERVICES)
    assert not any({"-v", "--volumes", "-V", "--renew-anon-volumes", "down", "rm"} & set(c)
                   for c in calls)


@pytest.mark.parametrize("name", OURS)
def test_ports_are_open_on_this_laptop_only(name):
    for port in OURS[name].get("ports", []):
        assert port.startswith("127.0.0.1:"), port


def test_the_lake_is_read_only_for_the_monitoring():
    for name, s in OURS.items():
        for v in s.get("volumes", []):
            source = v["source"] if isinstance(v, dict) else v.split(":")[0]
            if source.startswith("./"):
                closed = v.get("read_only") if isinstance(v, dict) else v.endswith(":ro")
                assert closed, f"{name}: {source}"
            if isinstance(v, dict) and "data" in v["target"]:
                assert v["read_only"]


def test_the_limits_together_are_under_the_plans_line():
    megabytes = sum(int(s["mem_limit"].removesuffix("m")) for s in OURS.values())
    assert megabytes <= 1.1 * 1024
    assert all("@sha256:" in s["image"] or s["image"].endswith(":dev") for s in OURS.values())


def test_no_secret_in_the_file():
    text = (ROOT / "docker-compose.yml").read_text()
    assert not re.search(r"(?i)(ADMIN_PASSWORD|EXPORTER_PG_PASSWORD):", text)
