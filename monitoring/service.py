"""Start and stop the monitoring: python -m monitoring.service up|stop|status (make monitor-...)

Two halves. The containers (compose profile `monitoring`): exporter, Prometheus, Alertmanager and
the alert log. And on the laptop itself the sampler, as a user service of systemd like Airflow's
parts: what it reads cannot be seen from inside a container.

The exporter gets a login of its own in Postgres. It is a member of the role `reader` (Phase 6): it
may read marts and ops, never raw, and it can write nowhere.
"""

from __future__ import annotations

import argparse
import json
import os
import secrets
import subprocess
import sys
import tempfile
import urllib.parse
import urllib.request
from pathlib import Path
from typing import Any

import psycopg
from psycopg import sql

from warehouse.config import WarehouseConfig

REPO = Path(__file__).resolve().parent.parent
UNIT = "valkyrie-sampler.service"
LOGIN = "monitor"
SERVICES = ("exporter", "alert-log", "prometheus", "alertmanager")
FROM_FOLDERS = ("prometheus", "alertmanager")           # they read their settings from the repo


class Refused(RuntimeError):
    """Not possible as things are; what to do stands in the text. Exit 2."""


def state() -> Path:
    return Path(os.environ.get("VALKYRIE_STATE") or Path.home() / ".local" / "state" / "valkyrie")


def compose(*args: str) -> None:
    """`up` builds the exporter's image, with our id: it reads a password that only we may read, and
    its other half writes into our folder. make has set APP_UID; without make this does (D10.10)."""
    subprocess.run(["docker", "compose", "--profile", "monitoring", *args], cwd=REPO, check=True,
                   env={"APP_UID": str(os.getuid()), **os.environ})


def systemctl(*args: str) -> str:
    done = subprocess.run(["systemctl", "--user", *args], capture_output=True, text=True,
                          check=False)
    return done.stdout.strip()


def password(name: str = "exporter_pg") -> str:
    """Made once, in a file that only its owner can read. The exporter gets that file, not a
    variable: `docker inspect` shows every variable. The dashboard has a file of its own."""
    file = state() / "secrets" / name
    if not file.exists():
        file.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
        handle, new = tempfile.mkstemp(dir=file.parent)            # 0600 from its first byte on
        with os.fdopen(handle, "w", encoding="utf-8") as f:
            f.write(secrets.token_hex(24))
        os.replace(new, file)
    return file.read_text(encoding="utf-8")


def prepare_login(conn: psycopg.Connection[Any], secret: str, login: str = LOGIN) -> None:
    """Every time the same: a login with the rights of `reader` and no others, 3 connections."""
    name = sql.Identifier(login)
    if not conn.execute("select 1 from pg_roles where rolname = 'reader'").fetchone():
        raise Refused("the warehouse was never loaded, so its role `reader` is not there: run make "
                      "warehouse, then make monitor-up again")
    if not conn.execute("select 1 from pg_roles where rolname = %s", (login,)).fetchone():
        conn.execute(sql.SQL("create role {} login").format(name))
    conn.execute(sql.SQL("alter role {} login nosuperuser nocreatedb nocreaterole noreplication "
                         "nobypassrls connection limit 3 password {}")
                 .format(name, sql.Literal(secret)))
    conn.execute(sql.SQL("alter role {} set default_transaction_read_only = on").format(name))
    conn.execute(sql.SQL("grant reader to {}").format(name))


def login() -> None:
    secret = password()
    cfg = WarehouseConfig.load()
    try:
        with psycopg.connect(**(cfg.connect_args() | {"connect_timeout": 3}),
                             autocommit=True) as conn:
            prepare_login(conn, secret)
    except psycopg.OperationalError:
        print("Postgres does not run: its numbers are missing until make warehouse-up. If this is "
              "the first time, run make monitor-up again after that: it makes the login")


def up() -> None:
    folder = state() / "monitoring"
    for name in ("alerts", "targets"):                    # Docker would make them as root
        (folder / name).mkdir(parents=True, exist_ok=True)
    login()
    if systemctl("is-active", UNIT) != "active":
        systemctl("reset-failed", UNIT)
        subprocess.run(["systemd-run", "--user", "--quiet", f"--unit={UNIT}", "--collect",
                        "-p", "Restart=always", "-p", "RestartSec=5", "-p", "MemoryMax=128M",
                        "-p", f"WorkingDirectory={REPO}", sys.executable, "-m",
                        "monitoring.sampler", "--state", str(state())], check=True)
    compose("up", "-d", "--build", "--wait", *(s for s in SERVICES if s not in FROM_FOLDERS))
    # Made new each time; what they know is in a volume and stays. A container keeps the folder it
    # was made with. After a change of branches that folder is gone, and it does not start ("no such
    # file or directory") or goes on with the old rules (WHAT_BROKE, Phase 5).
    compose("up", "-d", "--no-deps", "--force-recreate", "--wait", *FROM_FOLDERS)
    print("Prometheus answers on http://127.0.0.1:9090. Alerts are written to "
          f"{folder / 'alerts' / 'alerts.jsonl'}")


def stop() -> None:
    systemctl("stop", UNIT)
    compose("stop", *SERVICES)
    if systemctl("is-active", UNIT) == "active":
        raise RuntimeError("the sampler does not stop")
    print("The monitoring is stopped")


def ask(question: str) -> list[dict[str, Any]]:
    url = "http://127.0.0.1:9090/api/v1/query?" + urllib.parse.urlencode({"query": question})
    with urllib.request.urlopen(url, timeout=5) as answer:
        return list(json.load(answer)["data"]["result"])


def status() -> None:
    print(f"sampler: {systemctl('is-active', UNIT) or 'unknown'}")
    try:
        for row in ask("valkyrie_source_up"):
            said = "gives numbers" if row["value"][1] == "1" else "SILENT"
            print(f"source {row['metric']['source']}: {said}")
        firing = [row["metric"]["alertname"] for row in ask('ALERTS{alertstate="firing"}')]
        print(f"firing: {', '.join(firing) or 'none'}")
    except OSError as exc:
        print(f"Prometheus does not answer ({exc}). Start it with: make monitor-up")


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Start and stop the monitoring")
    p.add_argument("command", choices=("up", "stop", "status"))
    command = {"up": up, "stop": stop, "status": status}[p.parse_args(argv).command]
    try:
        command()
    except Refused as exc:
        print(f"monitoring: refused: {exc}", file=sys.stderr)
        return 2
    except (RuntimeError, subprocess.CalledProcessError, psycopg.Error) as exc:
        print(f"monitoring: failed: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
