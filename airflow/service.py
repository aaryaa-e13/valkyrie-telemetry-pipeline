"""`make airflow-up`, `airflow-stop`, `airflow-status`: Airflow on this laptop (Phase 7, D7.1).

Three processes (scheduler, Dag processor, API server with the page) run as services of the user's
own systemd, in one slice:

    a killed service starts again after 5 s, and so does one that ended because Postgres was away
    TimeoutStopSec=15: what is left of a killed scheduler gets SIGTERM first, but Airflow's idle
    workers ignore that; by default systemd then waits 90 s before it starts a new one (D7.3)
    MemoryMax for all of them and their tasks together, and no swap: without the swap line a
    process over the limit is moved to disk and lives on (tried in 7.0)
    OOMPolicy=continue: if a task's command takes too much, only that command is killed, and not
    the scheduler with it

They run while WSL has an open session of yours. When the last one ends, systemd may end them too;
"linger" would change that, and it is off on purpose. The next `make airflow-up` goes on.

Airflow's folder is outside the repo (VALKYRIE_AIRFLOW_HOME). It holds `airflow.env` (mode 600) with
secrets that are made on the first start: they are on no command line and in no log of ours. Its
database is `airflow` in our Postgres, with a login of its own that cannot read the warehouse.

Run it as `python -m airflow.service` with the repo's own .venv: there `airflow` is this folder,
because Airflow itself is only installed in .venv-airflow.

Exit codes: 0 done, 1 failed, 2 refused."""

from __future__ import annotations

import argparse
import base64
import json
import os
import secrets
import subprocess
import sys
import time
import urllib.request
from pathlib import Path

import psycopg
from psycopg import sql

from e2e import gold_run
from warehouse.config import WarehouseConfig

REPO = Path(__file__).resolve().parents[1]
AIRFLOW = REPO / ".venv-airflow" / "bin" / "airflow"
SLICE = "valkyrie-airflow.slice"
SERVICES = {"scheduler": ["scheduler"], "dag-processor": ["dag-processor"],
            "api-server": ["api-server"]}


class Refused(Exception):
    """Something has to be done first (exit 2)."""


def home() -> Path:
    default = Path.home() / ".local" / "state" / "valkyrie-airflow"
    return Path(os.environ.get("VALKYRIE_AIRFLOW_HOME") or default)


def port() -> int:
    return int(os.environ.get("VALKYRIE_AIRFLOW_PORT") or 8080)


def database() -> str:
    """Airflow's own database, and the login that owns it. Tests take another one."""
    return os.environ.get("VALKYRIE_AIRFLOW_DB") or "airflow"


def memory_max() -> str:
    return os.environ.get("VALKYRIE_AIRFLOW_MEMORY") or "1536M"


def unit(name: str) -> str:
    return f"valkyrie-airflow-{name}.service"


def systemctl(*args: str, check: bool = True) -> str:
    r = subprocess.run(["systemctl", "--user", *args], capture_output=True, text=True, check=False)
    if check and r.returncode != 0:
        raise RuntimeError(f"systemctl {' '.join(args)}: {r.stderr.strip()}")
    return r.stdout.strip()


# --- settings and secrets ---------------------------------------------------------------------
def settings(password: str, cfg: WarehouseConfig) -> dict[str, str]:
    """All of Airflow's settings that differ from its defaults."""
    args = cfg.connect_args(database())
    where = f"{database()}:{password}@{args['host']}:{args['port']}/{database()}"
    page = f"http://127.0.0.1:{port()}"
    return {
        "AIRFLOW_HOME": str(home()),
        "AIRFLOW__DATABASE__SQL_ALCHEMY_CONN": f"postgresql+psycopg2://{where}",
        # At most 5 connections per process; our Postgres allows 40 for everybody.
        "AIRFLOW__DATABASE__SQL_ALCHEMY_POOL_SIZE": "3",
        "AIRFLOW__DATABASE__SQL_ALCHEMY_MAX_OVERFLOW": "2",
        "AIRFLOW__CORE__EXECUTOR": "LocalExecutor",
        "AIRFLOW__CORE__PARALLELISM": "2",
        "AIRFLOW__CORE__LOAD_EXAMPLES": "False",
        "AIRFLOW__CORE__DAGS_FOLDER": str(REPO / "airflow" / "dags"),
        "AIRFLOW__CORE__EXECUTION_API_SERVER_URL": f"{page}/execution/",
        "AIRFLOW__API__HOST": "127.0.0.1",               # only this laptop can open the page
        "AIRFLOW__API__PORT": str(port()),
        "AIRFLOW__API__WORKERS": "1",
        "AIRFLOW__API__BASE_URL": page,
        "AIRFLOW__SCHEDULER__TASK_INSTANCE_HEARTBEAT_TIMEOUT": "60",
        # Only this check finds the tasks of a scheduler that died (the limit above is for the
        # tasks of the same one). By default it comes every 300 s, and the first look, at the start,
        # finds nothing if the old scheduler was alive less than 30 s ago (D7.3).
        "AIRFLOW__SCHEDULER__ORPHANED_TASKS_CHECK_INTERVAL": "30",
        # A task asks the API server before it starts our command, and that server is ready last. If
        # the port is still closed, a task gives up after 5 to 12 s with the default of 5 requests,
        # and its try is lost. With 10 it goes on asking for 85 s or more (D7.3b).
        "AIRFLOW__WORKERS__EXECUTION_API_RETRIES": "10",
        "AIRFLOW__USAGE_DATA_COLLECTION__ENABLED": "False"}


def write_env_file(cfg: WarehouseConfig) -> dict[str, str]:
    """`airflow.env` for the services. The secrets are made once and kept."""
    folder = home()
    folder.mkdir(parents=True, exist_ok=True)
    folder.chmod(0o700)
    path = folder / "airflow.env"
    old = dict(line.split("=", 1) for line in path.read_text().splitlines() if "=" in line) \
        if path.exists() else {}
    made = {"AIRFLOW__CORE__FERNET_KEY": base64.urlsafe_b64encode(os.urandom(32)).decode(),
            "AIRFLOW__API_AUTH__JWT_SECRET": secrets.token_urlsafe(48),
            "AIRFLOW__API__SECRET_KEY": secrets.token_urlsafe(48),
            "VALKYRIE_AIRFLOW_DB_PASSWORD": secrets.token_urlsafe(24)}
    kept = {k: old.get(k) or v for k, v in made.items()}
    env = {**settings(kept["VALKYRIE_AIRFLOW_DB_PASSWORD"], cfg), **kept}
    for name in ("VALKYRIE_LAKE", "WAREHOUSE_DB", "VALKYRIE_HEAVY_LOCK"):     # others, for tests
        if os.environ.get(name):
            env[name] = os.environ[name]
    write_secret(path, "".join(f"{k}={v}\n" for k, v in env.items()))
    return env


def write_secret(path: Path, text: str) -> None:
    """Only the owner can read it, from its first byte on; and it is there whole or not at all."""
    new = path.with_name(path.name + ".new")
    new.unlink(missing_ok=True)
    new.touch(mode=0o600)
    new.write_text(text, encoding="utf-8")
    new.replace(path)


def page_password_file() -> Path:
    return home() / "simple_auth_manager_passwords.json.generated"          # Airflow's own name


def write_page_password() -> None:
    """The page's login, made once. Airflow would make one itself, but it prints that into its
    log (seen in 7.0)."""
    if not page_password_file().exists():
        write_secret(page_password_file(), json.dumps({"admin": secrets.token_urlsafe(18)}) + "\n")


def prepare_database(cfg: WarehouseConfig, password: str) -> None:
    """The login and the database, if they are not there. It can read nothing of the warehouse:
    nobody gives it a right there."""
    with psycopg.connect(**cfg.connect_args("postgres"), autocommit=True) as conn:
        name = sql.Identifier(database())
        if not conn.execute("select 1 from pg_roles where rolname = %s", (database(),)).fetchone():
            conn.execute(sql.SQL("create role {} login").format(name))
        conn.execute(sql.SQL("alter role {} password {}").format(name, sql.Literal(password)))
        if not conn.execute("select 1 from pg_database where datname = %s",
                            (database(),)).fetchone():
            conn.execute(sql.SQL("create database {} owner {}").format(name, name))


# --- the three commands -------------------------------------------------------------------------
def up() -> None:
    if not AIRFLOW.exists():
        raise Refused("Airflow is not installed: run make venv-airflow first")
    if systemctl("is-system-running", check=False) not in ("running", "degraded"):
        raise Refused("systemd does not run for this user: `systemctl --user status` says why")
    cfg = WarehouseConfig.load()
    env = write_env_file(cfg)
    write_page_password()
    prepare_database(cfg, env["VALKYRIE_AIRFLOW_DB_PASSWORD"])
    subprocess.run([str(AIRFLOW), "db", "migrate"], env={**os.environ, **env}, cwd=home(),
                   check=True, stdout=subprocess.DEVNULL)
    systemctl("set-property", "--runtime", SLICE, f"MemoryMax={memory_max()}", "MemorySwapMax=0")
    for name, args in SERVICES.items():
        if systemctl("is-active", unit(name), check=False) in ("active", "activating"):
            continue
        systemctl("reset-failed", unit(name), check=False)
        subprocess.run(["systemd-run", "--user", "--quiet", f"--unit={unit(name)}",
                        f"--slice={SLICE}", "--collect", "-p", "Restart=always",
                        "-p", "RestartSec=5", "-p", "StartLimitIntervalSec=0",
                        "-p", "TimeoutStopSec=15",
                        "-p", "OOMPolicy=continue", "-p", f"WorkingDirectory={home()}",
                        "-p", f"EnvironmentFile={home() / 'airflow.env'}", str(AIRFLOW), *args],
                       check=True)
    wait_until_healthy()
    print(f"Airflow answers on http://127.0.0.1:{port()} (user admin; the password is in "
          f"{page_password_file()})")


def wait_until_healthy(limit_s: float = 120) -> None:
    """The page alone is not enough: without a scheduler it answers too, and nothing ever runs."""
    end, parts = time.monotonic() + limit_s, {}
    while time.monotonic() < end:
        try:
            with urllib.request.urlopen(f"http://127.0.0.1:{port()}/api/v2/monitor/health",
                                        timeout=5) as answer:
                said = json.loads(answer.read())
                parts = {n: said[n]["status"] for n in ("metadatabase", "scheduler",
                                                        "dag_processor")}
                if set(parts.values()) == {"healthy"}:
                    return
        except OSError:
            pass
        time.sleep(1)
    raise RuntimeError(f"not healthy within {limit_s:.0f} s ({parts or 'the page is silent'}); "
                       f"journalctl --user -u '{unit('*')}' says why. The services are still "
                       "there, and systemd starts each one that ends again every 5 s, until you "
                       "run: make airflow-stop")


def stop() -> None:
    """Ends the services and everything that they started; the database and the folder stay.
    A container is not theirs but Docker's: gold's is stopped afterwards (D7.4b)."""
    systemctl("stop", *(unit(n) for n in SERVICES), check=False)
    systemctl("stop", SLICE, check=False)
    left = [n for n in SERVICES if systemctl("is-active", unit(n), check=False) == "active"]
    if left:
        raise RuntimeError(f"still running: {', '.join(left)}")
    # Only now is the wrapper of a gold step surely dead. A `make gold` by hand lives: left alone.
    lake = gold_run.Paths(REPO / gold_run.Paths().control)
    if gold_run.stop_what_a_dead_run_left(lake, gold_run.docker_stop_container):
        print("gold was at work: its container is stopped, the next gold run goes on from there")
    print("Airflow is stopped")


def status() -> None:
    for name in SERVICES:
        state, restarts = (systemctl("show", unit(name), "-P", p) for p in
                           ("ActiveState", "NRestarts"))
        print(f"{name}: {state}, started again {restarts} times")
    print(f"memory: {systemctl('show', SLICE, '-P', 'MemoryCurrent')} bytes of {memory_max()}")


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Airflow on this laptop")
    p.add_argument("command", choices=("up", "stop", "status"))
    command = p.parse_args(argv).command
    try:
        {"up": up, "stop": stop, "status": status}[command]()
    except Refused as why:
        print(f"airflow-{command}: refused: {why}", file=sys.stderr)
        return 2
    except (RuntimeError, OSError, psycopg.Error, subprocess.CalledProcessError) as exc:
        print(f"airflow-{command}: failed: {exc}", file=sys.stderr)
        return 1
    return 0


if __name__ == "__main__":
    sys.exit(main())
