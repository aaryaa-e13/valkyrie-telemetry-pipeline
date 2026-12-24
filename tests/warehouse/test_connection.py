"""`make warehouse-up` ends with one connection (F4): a new password in .env does not reach an old
volume."""

from __future__ import annotations

from typing import Any

import pytest

from warehouse.password import check_connection


def test_the_right_password_connects(db: dict[str, Any]) -> None:
    assert check_connection(db) == (0, "Postgres accepts the password from .env")


def test_a_wrong_password_ends_with_exit_2_and_says_what_to_do(db: dict[str, Any]) -> None:
    code, text = check_connection({**db, "password": "wr0ng-secret"})
    assert code == 2
    assert "copy WAREHOUSE_PASSWORD from the old .env" in text
    assert "volume" in text and "wr0ng-secret" not in text


@pytest.mark.parametrize("change", [{"port": 1}, {"dbname": "no_such_database"}])
def test_another_problem_is_exit_1_and_does_not_blame_the_password(db: dict[str, Any],
                                                                   change: dict[str, Any]) -> None:
    code, text = check_connection({**db, **change})
    assert code == 1 and "WAREHOUSE_PASSWORD" not in text
