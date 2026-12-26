"""The dashboard's own login in Postgres: python -m dashboard.login (make dashboard does it)

Like the exporter's (Phase 8): a member of the role `reader`, read-only, three connections. And with
three time limits, because a dashboard must never hold up a build: a statement ends after 10 s, it
waits at most 2 s for a table, and a forgotten transaction is ended after 5 s.
"""

from __future__ import annotations

import os
import sys
from collections.abc import Mapping
from typing import Any

import psycopg
from psycopg import sql

from monitoring import service
from warehouse.config import ConfigError, WarehouseConfig
from warehouse.password import check_connection

LOGIN, SECRET_FILE = "dashboard", "dashboard_pg"
LIMITS = {"statement_timeout": "10s", "lock_timeout": "2s",
          "idle_in_transaction_session_timeout": "5s"}


def name(env: Mapping[str, str] | None = None) -> str:
    return (os.environ if env is None else env).get("DASHBOARD_LOGIN") or LOGIN


def password() -> str:
    """Made once, in a file that only its owner can read."""
    return service.password(SECRET_FILE)


def prepare(conn: psycopg.Connection[Any], secret: str, login: str) -> None:
    """Every time the same, so it can run at each start."""
    if not conn.execute("select 1 from pg_roles where rolname = 'reader'").fetchone():
        raise service.Refused("the warehouse was never loaded, so its role `reader` is not there: "
                              "run make warehouse first")
    service.prepare_login(conn, secret, login)
    for setting, value in LIMITS.items():
        conn.execute(sql.SQL("alter role {} set {} = {}").format(
            sql.Identifier(login), sql.Identifier(setting), sql.Literal(value)))


def main() -> int:
    try:
        args = WarehouseConfig.load().connect_args()
        code, said = check_connection(args)
        if code:
            print(f"no login for the dashboard. {said}\nIs Postgres off? Run make warehouse-up.",
                  file=sys.stderr)
            return code
        with psycopg.connect(**args, autocommit=True) as conn:
            prepare(conn, password(), name())
    except (service.Refused, ConfigError) as exc:
        print(f"no login for the dashboard: {exc}", file=sys.stderr)
        return 2
    except psycopg.Error as exc:                  # the class only: a statement holds the secret
        print(f"no login for the dashboard: Postgres said {type(exc).__name__}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
