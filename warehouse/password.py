"""The password of `make warehouse-up`: writes a random one into .env unless there is one, and with
--check tries one connection, after Postgres is up (exit 2: another password, F4 in D6.3b)."""

from __future__ import annotations

import secrets
import sys
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import psycopg

from warehouse.config import ENV_FILE, WarehouseConfig, read_env_file

NAME = "WAREHOUSE_PASSWORD"


def ensure_password(env_file: Path = ENV_FILE) -> bool:
    """True if a password was written. Every other line of the file stays as it is."""
    if read_env_file(env_file).get(NAME):
        return False
    lines = env_file.read_text(encoding="utf-8").splitlines() if env_file.is_file() else []
    kept = [x for x in lines if x.strip() != f"{NAME}="]
    env_file.write_text("\n".join([*kept, f"{NAME}={secrets.token_hex(24)}"]) + "\n",
                        encoding="utf-8")
    env_file.chmod(0o600)
    return True


def check_connection(connect_args: Mapping[str, Any]) -> tuple[int, str]:
    """(exit code, what to say). Postgres takes POSTGRES_PASSWORD only when its volume is new: a
    second clone or a deleted .env has a new password, and the volume keeps the old one."""
    try:
        psycopg.connect(**connect_args).close()
    except psycopg.OperationalError as exc:
        if "password authentication failed" not in str(exc):
            return 1, f"Postgres does not answer: {str(exc).strip()[:300]}"
        return 2, (f"The password in .env is not the one that Postgres' data volume was made with."
                   f"\n  - You have the old .env (another clone?): copy {NAME} from the old .env "
                   "into this one."
                   f"\n  - It is lost: give Postgres the one from .env, typed at its prompt:\n"
                   f"      docker exec -it valkyrie-postgres psql -U {connect_args['user']} -c "
                   "'\\password'\n"
                   "  The volume holds the warehouse. Do not delete it for this.")
    return 0, "Postgres accepts the password from .env"


if __name__ == "__main__":
    if sys.argv[1:] == ["--check"]:
        code, text = check_connection(WarehouseConfig.load().connect_args())
        print(text, file=sys.stderr if code else sys.stdout)
        sys.exit(code)
    if ensure_password():
        print(f"wrote a random {NAME} into .env (not in git)")
    sys.exit(0)
