"""How dbt is started (Phase 6, D6.2). No dbt and no Postgres needed."""

from __future__ import annotations

from pathlib import Path

import yaml

from warehouse.dbt_run import PROJECT, dbt_command, dbt_env

ARGS = {"host": "h", "port": 1, "user": "u", "password": "geheim", "dbname": "d"}


def test_the_password_is_not_on_the_command_line_and_dbt_hides_it_in_its_logs() -> None:
    assert "geheim" not in " ".join(dbt_command(["build"], 1))
    assert [k for k, v in dbt_env(ARGS).items() if v == "geheim"] == [
        "DBT_ENV_SECRET_WAREHOUSE_PASSWORD"]
    assert "geheim" not in (PROJECT / "profiles.yml").read_text(encoding="utf-8")


def test_dbt_contacts_nothing_but_postgres() -> None:
    env = dbt_env(ARGS)
    assert env["DBT_SEND_ANONYMOUS_USAGE_STATS"] == "false"
    project = yaml.safe_load((PROJECT / "dbt_project.yml").read_text(encoding="utf-8"))
    assert project["flags"]["send_anonymous_usage_stats"] is False
    assert "--no-version-check" in dbt_command(["build"], 1)
    assert not (PROJECT / "packages.yml").exists()             # nothing to download


def test_a_second_build_goes_to_other_schemas_and_folders(tmp_path: Path) -> None:
    assert dbt_env(ARGS)["WAREHOUSE_SCHEMA_PREFIX"] == ""
    assert dbt_env(ARGS, "full_")["WAREHOUSE_SCHEMA_PREFIX"] == "full_"
    assert str(tmp_path / "target") in dbt_command(["build"], 1, tmp_path)


def test_no_path_of_the_project_leaves_its_folder() -> None:
    """dbt writes a compiled copy of every file to target/run/<its path>. With ".." in the path
    that lies outside of target, and can overwrite the file itself."""
    text = (PROJECT / "dbt_project.yml").read_text(encoding="utf-8")
    paths = [p for k, v in yaml.safe_load(text).items() if k.endswith("-paths") for p in v]
    assert ".." not in text and "env_var" not in text
    assert not [p for p in paths if Path(p).is_absolute()]
