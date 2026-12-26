"""The warehouse's settings and its compose service (Phase 6, D6.1). No Postgres needed."""

from __future__ import annotations

import re
from pathlib import Path

import pytest
import yaml

from warehouse.config import ConfigError, WarehouseConfig, read_env_file
from warehouse.password import ensure_password

ROOT = Path(__file__).resolve().parents[2]


def test_environment_beats_the_env_file_and_the_file_beats_the_defaults(tmp_path: Path) -> None:
    f = tmp_path / ".env"
    f.write_text("# a comment=1\nWAREHOUSE_PORT=6000\nWAREHOUSE_USER=file\n"
                 "WAREHOUSE_PASSWORD=a=b\n\n")
    c = WarehouseConfig.load({"WAREHOUSE_USER": "env"}, f)
    assert (c.port, c.user, c.password, c.host) == (6000, "env", "a=b", "127.0.0.1")


def test_without_a_password_it_says_what_to_do(tmp_path: Path) -> None:
    with pytest.raises(ConfigError, match="make warehouse-up"):
        WarehouseConfig.load({}, tmp_path / "none")


def test_the_password_is_not_printed() -> None:
    config = WarehouseConfig(password="geheim")
    assert "geheim" not in repr(config) and "geheim" not in repr(config.connect_args())
    assert config.connect_args()["password"] == "geheim"


@pytest.mark.parametrize("before", [None, "", "A=1\n", "A=1\nWAREHOUSE_PASSWORD=\nB=2"])
def test_a_missing_password_is_written_once_and_nothing_else_changes(
        tmp_path: Path, before: str | None) -> None:
    f = tmp_path / ".env"
    if before is not None:
        f.write_text(before)
    others = {k: v for k, v in read_env_file(f).items() if k != "WAREHOUSE_PASSWORD"}
    assert ensure_password(f) is True
    after = read_env_file(f)
    assert len(after.pop("WAREHOUSE_PASSWORD")) == 48 and after == others
    text = f.read_text()
    assert ensure_password(f) is False and f.read_text() == text
    assert f.stat().st_mode & 0o077 == 0                       # readable by the owner only


def test_the_postgres_service_is_local_pinned_and_optional() -> None:
    services = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))[
        "services"]
    pg = services["postgres"]
    assert pg["profiles"] == ["warehouse"]
    assert re.fullmatch(r"postgres:18\.7@sha256:[0-9a-f]{64}", pg["image"])
    assert [p.split(":")[0] for p in pg["ports"]] == ["127.0.0.1"]
    # ":?" would stop Kafka's and Spark's commands too when no password is set
    assert pg["environment"]["POSTGRES_PASSWORD"] == "${WAREHOUSE_PASSWORD:-}"
    assert "client_connection_check_interval=1s" in pg["command"]
    assert "jit=off" in pg["command"]                          # D6.3b


def test_postgres_never_gets_a_lost_health_check() -> None:
    """As number 1 of its container Postgres would take it for a crash and restart (WHAT_BROKE)."""
    services = yaml.safe_load((ROOT / "docker-compose.yml").read_text(encoding="utf-8"))["services"]
    assert services["postgres"]["init"] is True


def test_no_password_in_the_example_file() -> None:
    assert read_env_file(ROOT / ".env.example")["WAREHOUSE_PASSWORD"] == ""


def test_the_warehouse_tests_do_not_start_the_spark_suite() -> None:
    text = (ROOT / ".github/workflows/spark.yml").read_text(encoding="utf-8")
    paths = yaml.load(text, Loader=yaml.BaseLoader)["on"]["push"]["paths"]
    # GitHub reads the list from top to bottom: the exception must come after "tests/**"
    assert paths.index("!tests/warehouse/**") == paths.index("tests/**") + 1
