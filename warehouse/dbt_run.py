"""Runs dbt from its own environment, .venv-dbt, against one database (Phase 6, D6.2).

The connection goes to dbt as environment variables, so no password is on a command line or in a
file. dbt's usage statistics and its version check are off: it contacts nothing but Postgres.
"""

from __future__ import annotations

import json
import os
import subprocess
from collections.abc import Mapping, Sequence
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
PROJECT = ROOT / "warehouse" / "dbt"
DBT = ROOT / ".venv-dbt" / "bin" / "dbt"
# How long our sessions wait for a table that somebody reads. Without a limit they wait for ever,
# and every reader who comes later waits behind them (D6.6b).
LOCK_TIMEOUT_S = 10.0


def dbt_command(args: Sequence[str], load_id: int | None, output: Path | None = None,
                project: Path = PROJECT) -> list[str]:
    """`load_id`: the load that this build reads; dbt refuses to build without one (F1, D6.3b).
    `output`: a folder for dbt's compiled files and logs (default: inside the project)."""
    folder = output or project
    return [os.environ.get("DBT_BIN") or str(DBT), "--no-version-check", "--no-use-colors", *args,
            "--project-dir", str(project), "--profiles-dir", str(project),
            "--target-path", str(folder / "target"), "--log-path", str(folder / "logs"),
            *(["--vars", json.dumps({"load_id": load_id})] if load_id is not None else [])]


def lock_option(seconds: float) -> str:
    """The limit as an option of a new Postgres session."""
    return f"-c lock_timeout={int(seconds * 1000)}"


def dbt_env(connect_args: Mapping[str, Any], schema_prefix: str = "",
            lock_timeout_s: float = LOCK_TIMEOUT_S) -> dict[str, str]:
    return {**os.environ, "WAREHOUSE_HOST": str(connect_args["host"]),
            "WAREHOUSE_PORT": str(connect_args["port"]),
            "WAREHOUSE_USER": str(connect_args["user"]),
            "WAREHOUSE_DB": str(connect_args["dbname"]),
            "DBT_ENV_SECRET_WAREHOUSE_PASSWORD": str(connect_args["password"]),
            "WAREHOUSE_SCHEMA_PREFIX": schema_prefix, "PGOPTIONS": lock_option(lock_timeout_s),
            "DBT_SEND_ANONYMOUS_USAGE_STATS": "false", "DO_NOT_TRACK": "1", "NO_COLOR": "1"}


def run_dbt(args: Sequence[str], connect_args: Mapping[str, Any], *, load_id: int | None,
            schema_prefix: str = "", project: Path = PROJECT, output: Path | None = None,
            timeout_s: float = 600, lock_timeout_s: float = LOCK_TIMEOUT_S
            ) -> subprocess.CompletedProcess[str]:
    """dbt's own exit codes: 0 fine, 1 a model or test failed, 2 an unhandled error.

    setpriv: if this process is killed, the kernel kills dbt too. Otherwise dbt would go on
    building with nobody to check the result, next to the run that comes after."""
    env = dbt_env(connect_args, schema_prefix, lock_timeout_s)
    command = ["setpriv", "--pdeathsig", "KILL",
               *dbt_command(args, load_id, output, project)]
    return subprocess.run(command, env=env, cwd=ROOT, capture_output=True,
                          text=True, timeout=timeout_s, check=False)
