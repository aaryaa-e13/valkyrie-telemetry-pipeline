"""A login of its own and a clean cache for the dashboard's tests (Phase 9)."""

from __future__ import annotations

import os
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import psycopg
import pytest
import streamlit as st
from psycopg import sql
from streamlit.testing.v1 import AppTest

from dashboard import login
from tests.warehouse.conftest import scratch_database
from tests.warehouse.pipelines import pipeline
from warehouse.config import WarehouseConfig

APP = Path(__file__).resolve().parents[2] / "dashboard" / "start" / "app.py"
Args = dict[str, Any]
Open = Callable[..., AppTest]


@pytest.fixture(scope="module")
def role(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Args]:
    """Settings of a login like the dashboard's, under a name of its own. It gets the real rights:
    `prepare` is what make dashboard calls. Roles belong to the server, so it is dropped."""
    name, state = f"dash_test_{os.getpid()}", tmp_path_factory.mktemp("state")
    with pytest.MonkeyPatch.context() as env:
        env.setenv("VALKYRIE_STATE", str(state))
        env.setenv("DASHBOARD_LOGIN", name)
        env.delenv("DASHBOARD_SOURCE", raising=False)
        # A new cluster (CI) has no role `reader` until some warehouse was prepared.
        with scratch_database() as db, psycopg.connect(**db, autocommit=True) as owner:
            from warehouse.loader.load import prepare_database
            prepare_database(owner)
            for _ in range(2):                                # the second start changes nothing
                login.prepare(owner, login.password(), name)
        yield {"user": name, "password": login.password()}
    with psycopg.connect(**WarehouseConfig.load().connect_args("postgres"), autocommit=True) as c:
        c.execute(sql.SQL("drop role if exists {}").format(sql.Identifier(name)))


@pytest.fixture(autouse=True)
def _no_source_from_another_test() -> Iterator[None]:
    st.cache_resource.clear()
    yield
    st.cache_resource.clear()


@pytest.fixture
def show(role: Args, monkeypatch: pytest.MonkeyPatch) -> Open:
    """Draws a page: show("matches", db) from Postgres, show("matches", snapshot=folder)."""
    def draw(page: str, db: Args | None = None, snapshot: Path | None = None) -> AppTest:
        if db is not None:
            monkeypatch.setenv("WAREHOUSE_DB", str(db["dbname"]))
        if snapshot is not None:
            monkeypatch.setenv("DASHBOARD_SOURCE", "snapshot")
            monkeypatch.setenv("DASHBOARD_SNAPSHOT", str(snapshot))
        at = AppTest.from_file(str(APP), default_timeout=60).run()
        if page != "champions":
            at.switch_page(f"../pages/{page}.py").run()
        assert not at.exception, at.exception
        return at
    return draw


@pytest.fixture(scope="module")
def released(tmp_path_factory: pytest.TempPathFactory) -> Iterator[Args]:
    """The fixture lake's cut 2, released by the real pipeline. Tests take a copy."""
    from tests.warehouse.lakes import lake_at
    tmp = tmp_path_factory.mktemp("released")
    with scratch_database() as db:
        assert pipeline(db, lake_at(2, tmp), tmp).code == 0
        yield db


@pytest.fixture
def db(released: Args) -> Iterator[Args]:
    with scratch_database(released["dbname"]) as copy:
        yield copy


def texts(at: AppTest) -> str:
    """Every word on the page."""
    parts = [e.value for kind in ("title", "markdown", "caption", "error", "warning", "info",
                                  "subheader") for e in at.get(kind)]
    return "\n".join([*map(str, parts), *(f"{m.label}: {m.value}" for m in at.metric)])
