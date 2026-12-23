"""Writes a random WAREHOUSE_PASSWORD into .env, unless there is one (`make warehouse-up`)."""

from __future__ import annotations

import secrets
import sys
from pathlib import Path

from warehouse.config import ENV_FILE, read_env_file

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


if __name__ == "__main__":
    if ensure_password():
        print(f"wrote a random {NAME} into .env (not in git)")
    sys.exit(0)
