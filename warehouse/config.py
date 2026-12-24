"""Where the warehouse's Postgres is: environment variables first, then .env, then defaults.

Docker Compose reads .env by itself; Python does not, so the few lines here do it. The password
has no default: without one, connecting is refused with a message that says what to do.
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass, field
from pathlib import Path

ENV_FILE = Path(__file__).resolve().parents[1] / ".env"


class ConfigError(Exception):
    """The settings do not say how to reach Postgres."""


def read_env_file(path: Path) -> dict[str, str]:
    """KEY=VALUE lines of a .env file; {} if there is none. Later lines win, as in Compose."""
    if not path.is_file():
        return {}
    out = {}
    for line in path.read_text(encoding="utf-8").splitlines():
        key, eq, value = line.strip().partition("=")
        if eq and not key.startswith("#"):
            out[key.strip()] = value.strip()
    return out


class Secret(str):
    """A text that no traceback, log or failing test prints. Its value works as usual."""

    def __repr__(self) -> str:
        return "'***'"


@dataclass(frozen=True)
class WarehouseConfig:
    host: str = "127.0.0.1"
    port: int = 5433
    user: str = "valkyrie"
    database: str = "valkyrie"
    password: str = field(default="", repr=False)         # never printed

    @classmethod
    def load(cls, env: Mapping[str, str] | None = None,
             env_file: Path = ENV_FILE) -> WarehouseConfig:
        values = {**read_env_file(env_file), **(os.environ if env is None else env)}
        d = cls()
        cfg = cls(host=values.get("WAREHOUSE_HOST") or d.host,
                  port=int(values.get("WAREHOUSE_PORT") or d.port),
                  user=values.get("WAREHOUSE_USER") or d.user,
                  database=values.get("WAREHOUSE_DB") or d.database,
                  password=values.get("WAREHOUSE_PASSWORD") or "")
        if not cfg.password:
            raise ConfigError("WAREHOUSE_PASSWORD is not set, neither in the environment nor in "
                              ".env: `make warehouse-up` writes one into .env")
        return cfg

    def connect_args(self, database: str | None = None) -> dict[str, str | int]:
        """Arguments for psycopg.connect."""
        return {"host": self.host, "port": self.port, "user": self.user,
                "password": Secret(self.password), "dbname": database or self.database,
                "connect_timeout": 10}
