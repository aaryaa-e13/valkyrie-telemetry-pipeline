"""gold -> load -> build -> compare -> release (Phase 7, D7.2).

**The day of a run has no meaning for the data.** A run always takes the newest state of the lake,
because late events change old matches. So a run for an old day loads what is new today.

**Switching it on starts a run at once:** the last 03:00 that was missed. Earlier ones are not made
up for.

Each task starts one command that also works without Airflow, and that can be repeated. Correctness
is in the commands: they refuse, they hold their own locks, and release alone refuses a build that
was not found equal to gold. Airflow adds the order, the tries, the history and the page.
"""

from __future__ import annotations

from datetime import timedelta
from typing import Any

import pendulum
from airflow.sdk import dag, task
from airflow.sdk.exceptions import AirflowFailException
from commands import (
    WAIT_FOR_VERIFY_S,
    Failed,
    Refused,
    die_with_parent,
    gold_command,
    never_next_to_verify,
    run_command,
    said,
    warehouse_command,
)

MINUTE = 60
# The command's own limit. Airflow's also counts the wait for verify, and is a minute longer: 30 s
# of it are for the command's end.
LIMITS = {"gold": 15 * MINUTE, "load": 10 * MINUTE, "build": 10 * MINUTE,
          "compare": 5 * MINUTE, "release": 1 * MINUTE}


def settings(name: str, retries: int, wait_s: int = 60) -> dict[str, Any]:
    """At least 60 s between two tries: a killed try's sessions in Postgres are gone by then."""
    return {"task_id": name, "retries": retries, "retry_delay": timedelta(seconds=wait_s),
            "execution_timeout": timedelta(seconds=WAIT_FOR_VERIFY_S + LIMITS[name] + MINUTE)}


def run(name: str, *arguments: Any) -> list[str]:
    die_with_parent()
    try:
        command = gold_command() if name == "gold" else warehouse_command(name, *arguments)
        with never_next_to_verify():
            return run_command(command, LIMITS[name])
    except Refused as why:
        raise AirflowFailException(f"refused, so never tried again: {why}") from why
    except Failed as why:
        if why.found_differences():
            raise AirflowFailException(f"different from gold, so never tried again: {why}") from why
        raise


@dag(dag_id="gold_warehouse", schedule="0 3 * * *", catchup=False, max_active_runs=1,
     start_date=pendulum.datetime(2026, 12, 1, tz="UTC"), is_paused_upon_creation=True,
     tags=["valkyrie"], doc_md=__doc__)
def gold_warehouse() -> None:
    @task(**settings("gold", retries=2, wait_s=120))
    def gold() -> None:
        run("gold")

    @task(**settings("load", retries=2))
    def load() -> int:
        """An "up to date" load hands on its id too: build and compare heal what a kill left."""
        return int(said(run("load"), "load")["load_id"])

    @task(**settings("build", retries=2))
    def build(load_id: int) -> None:
        run("build", load_id)

    # A difference is never compared again (`run`): the same marts against the same gold give the
    # same answer. The tries are for a human who is at work just then, or a lost connection.
    @task(**settings("compare", retries=2))
    def compare(load_id: int) -> None:
        run("compare", load_id)

    @task(**settings("release", retries=2))
    def release(load_id: int) -> None:
        run("release", load_id)

    load_id = load()
    gold() >> load_id
    build(load_id) >> compare(load_id) >> release(load_id)


gold_warehouse()
