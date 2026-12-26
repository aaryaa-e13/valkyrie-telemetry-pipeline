"""The new check of old versions against the old one, on the same broken copies (10b.0, D10.5).

`old_check` is the check that ran until 26 December 2026: Spark opens every file again for every
version. It is slow and right, so it is the judge here."""

from __future__ import annotations

import json
import shutil
from collections.abc import Callable
from pathlib import Path
from typing import Any

import pytest

pytest.importorskip("pyspark")

from pyspark.sql import SparkSession  # noqa: E402

from common import delta_log as dl  # noqa: E402
from streaming import version_check as vc  # noqa: E402

VERSIONS = 11                                   # 0 to 10, with checkpoints at 4 and 8
OPTIMIZED = 6                                   # this version joins the files of 0 to 5


def old_check(spark: SparkSession, table: str) -> list[int]:
    """The versions that do not hold what the log says."""
    from pyspark.sql import functions as F

    commits, bad = dl.read_commits(Path(table)), []
    for v in range(len(commits)):
        said = int(dl.reconcile(commits[: v + 1])["records"])
        try:
            df = spark.read.format("delta").option("versionAsOf", v).load(table)
            files = df.select(F.input_file_name().alias("f")).groupBy("f").count().collect()
            got: Any = sum(r["count"] for r in files)
        except Exception as exc:  # noqa: BLE001 (a version that does not read)
            got = type(exc).__name__
        if got != said:
            bad.append(v)
    return bad


@pytest.fixture(scope="module")
def whole(spark: SparkSession, tmp_path_factory: pytest.TempPathFactory) -> Path:
    """11 versions with 2 rows each; version 6 is an OPTIMIZE."""
    t = tmp_path_factory.mktemp("whole") / "t"
    for v in range(VERSIONS):
        if v == OPTIMIZED:
            spark.sql(f"OPTIMIZE delta.`{t}`").collect()
        else:
            (spark.createDataFrame([(f"e{v}-{j}", f"d{v % 2}") for j in range(2)],
                                   "event_id string, day string").repartition(1)
             .write.format("delta").mode("append").partitionBy("day")
             .option("delta.checkpointInterval", "4").save(str(t)))
    assert dl.current_version(t) == VERSIONS - 1 and vc.checkpoints(str(t)) == [4, 8]
    return t


def file_of(table: Path, version: int) -> str:
    """The data file that this version added."""
    [name] = [k.path for v, live in dl.states(dl.read_commits(table)) if v == version
              for k in live if k.path in json.dumps(dl.read_commit(table, version))]
    return name


def rewrite(spark: SparkSession, file: Path, change: Callable[[Any], Any]) -> None:
    """A Parquet file with other rows under the same name, as Spark would write it."""
    new = file.parent.parent / "rewritten"
    change(spark.read.parquet(str(file))).coalesce(1).write.parquet(str(new))
    [part] = new.glob("part-*.parquet")
    shutil.move(part, file)
    (file.parent / f".{file.name}.crc").unlink(missing_ok=True)      # Hadoop's sum of the old bytes
    shutil.rmtree(new)


def checkpoint(table: Path, version: int) -> Path:
    return table / "_delta_log" / f"{version:020d}.checkpoint.parquet"


def lose_a_file(spark: SparkSession, t: Path) -> None:
    (t / file_of(t, 1)).unlink()


def lose_a_row(spark: SparkSession, t: Path) -> None:
    rewrite(spark, t / file_of(t, 5), lambda df: df.limit(1))


def damage_a_file(spark: SparkSession, t: Path) -> None:
    f = t / file_of(t, 7)
    f.write_bytes(f.read_bytes()[:40])
    (f.parent / f".{f.name}.crc").unlink(missing_ok=True)


def a_wrong_number_in_the_log(spark: SparkSession, t: Path) -> None:
    f = t / "_delta_log" / f"{2:020d}.json"
    text = f.read_text()
    assert text.count('\\"numRecords\\":2') == 1
    f.write_text(text.replace('\\"numRecords\\":2', '\\"numRecords\\":3'))
    (f.parent / f".{f.name}.crc").unlink(missing_ok=True)


def a_file_is_gone_from_a_checkpoint(spark: SparkSession, t: Path) -> None:
    gone = file_of(t, 7)
    rewrite(spark, checkpoint(t, 8), lambda df: df.where(f"add is null or add.path != '{gone}'"))


def the_same_in_one_that_heals(spark: SparkSession, t: Path) -> None:
    """Version 6 replaces the file, so versions 4 and 5 are wrong, and 6 and 7 are right again."""
    gone = file_of(t, 3)
    rewrite(spark, checkpoint(t, 4), lambda df: df.where(f"add is null or add.path != '{gone}'"))


def damage_a_checkpoint(spark: SparkSession, t: Path) -> None:
    c = checkpoint(t, 4)
    c.write_bytes(b"PAR1" + b"\0" * 200 + b"PAR1")
    (c.parent / f".{c.name}.crc").unlink(missing_ok=True)


WRONG = {lose_a_file: [1, 2, 3, 4, 5], lose_a_row: [5], damage_a_file: [7, 8, 9, 10],
         a_wrong_number_in_the_log: [2, 3, 4, 5], a_file_is_gone_from_a_checkpoint: [8, 9, 10],
         the_same_in_one_that_heals: [4, 5], damage_a_checkpoint: [4, 5, 6, 7]}


def test_a_whole_table(spark: SparkSession, whole: Path) -> None:
    assert old_check(spark, str(whole)) == []
    found = vc.check(spark, str(whole))
    assert found["mismatch_count"] == 0, found
    assert (found["versions_checked"], found["files_opened"]) == (VERSIONS, 12)
    assert (found["checkpoints_read"], found["versions_opened_by_delta"]) == (2, 3)   # 3, 7, 10


@pytest.mark.parametrize("fault", WRONG, ids=lambda f: f.__name__)
def test_the_new_check_finds_what_the_old_one_finds(
        spark: SparkSession, whole: Path, tmp_path: Path,
        fault: Callable[[SparkSession, Path], None]) -> None:
    t = tmp_path / "broken"                      # a new path: Delta remembers nothing
    shutil.copytree(whole, t)
    fault(spark, t)
    old = old_check(spark, str(t))
    again = tmp_path / "again"
    shutil.copytree(t, again)
    new = vc.check(spark, str(again))
    print("FAULT", fault.__name__, "old", old, "new", new["mismatches"])
    assert old == WRONG[fault]
    assert [m["version"] for m in new["mismatches"]] == old
