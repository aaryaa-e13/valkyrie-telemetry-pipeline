"""Phase 4 slice 1 (plan 5.8): the maintenance job's `log-protect` op on real Delta 4.4.1
tables, judged by the wrapper's own checks (`streaming.log_protection`).

The rehearsal (S1.0) runs the whole command on a copy of the live lake; this file keeps the
job's side in the suite: a table without the property gets exactly one ALTER, whose commit
passes `protect_commit_problems` (only commitInfo SET TBLPROPERTIES and metaData, equal to
the metaData before except the property); a protected table is skipped with no commit; a
second run adds nothing; the rows read the same. Tables are made as the live ones were,
with the session default key unset (as pin L5a does): the property absent, or set at
creation ("true", C2; "false", a table created protected).
"""

from __future__ import annotations

import contextlib
from collections.abc import Iterator
from pathlib import Path

from pyspark.sql import SparkSession

from streaming import log_protection as lp
from streaming import maintenance as m

DEFAULT_KEY = "spark.databricks.delta.properties.defaults.enableExpiredLogCleanup"


@contextlib.contextmanager
def _default_unset(spark: SparkSession) -> Iterator[None]:
    saved = spark.conf.get(DEFAULT_KEY, None)
    spark.conf.unset(DEFAULT_KEY)
    try:
        yield
    finally:
        if saved is not None:
            spark.conf.set(DEFAULT_KEY, saved)


def _table(spark: SparkSession, t: Path, cleanup: str | None) -> str:
    """Version 0 creates an append-only table (as the job does), 1-3 append one row each."""
    from delta.tables import DeltaTable

    with _default_unset(spark):
        b = (DeltaTable.createIfNotExists(spark).location(str(t)).addColumn("id", "BIGINT")
             .property("delta.appendOnly", "true"))
        if cleanup is not None:
            b = b.property(lp.PROPERTY, cleanup)
        b.execute()
    for i in range(3):
        spark.range(i, i + 1).coalesce(1).write.format("delta").mode("append").save(str(t))
    return str(t)


def test_log_protect_alters_each_table_once_and_the_commit_passes_the_wrappers_check(
        spark: SparkSession, tmp_path: Path) -> None:
    tables = {c or "absent": _table(spark, tmp_path / (c or "absent"), c)
              for c in (None, "true", "false")}
    assert lp.PROPERTY not in lp.table_properties(tables["absent"])
    assert lp.table_properties(tables["true"])[lp.PROPERTY] == "true"
    assert lp.is_protected(tables["false"]) and lp.protect_commits(tables["false"]) == [0]
    before = {k: lp.log_versions(t)[-1] for k, t in tables.items()}
    assert before == {"absent": 3, "true": 3, "false": 3}
    meta = {k: lp.metadata_at(t, before[k])[1] for k, t in tables.items()}

    recs = {k: m.run_table(spark, "log-protect", k, t, 168) for k, t in tables.items()}
    for k in ("absent", "true"):
        t, v = tables[k], before[k] + 1
        assert (recs[k]["version_after"], recs[k]["protected_after"]) == (v, True), recs[k]
        assert "skipped" not in recs[k] and m.table_failed("log-protect", recs[k]) is None
        actions = lp.read_actions(t, v)
        assert lp.protect_commit_problems(meta[k], actions) == [], actions
        assert lp.protect_commits(t) == [v]
        assert lp.problems_after(t, before[k]) == []          # what M3 accepts on bronze
        assert lp.completeness_problem(lp.log_versions(t)) is None
    assert recs["false"]["skipped"] == "already protected", recs["false"]
    assert recs["false"]["version_after"] == before["false"]
    assert m.table_failed("log-protect", recs["false"]) is None

    again = [m.run_table(spark, "log-protect", k, t, 168) for k, t in tables.items()]
    assert all(r.get("skipped") == "already protected" and r["protected_after"]
               and r["version_after"] == r["version_before"] for r in again), again
    for t in tables.values():
        assert sorted(r.id for r in spark.read.format("delta").load(t).collect()) == [0, 1, 2]
