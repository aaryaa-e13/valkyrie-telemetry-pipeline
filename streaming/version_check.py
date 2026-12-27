"""Does every old version of a Delta table still hold the rows that its log says? (10b.0, D10.5)

The check after OPTIMIZE and VACUUM. Until 26 December 2026 Spark opened every file again for each
version: four hours for the live lake's 2,046 versions. A data file never changes, so four smaller
questions together give the same answer:

1. Spark opens every file that any version lists ONCE, and counts its rows.
2. Our own log reader (common/delta_log.py, no Spark) walks the log from version 0 on and adds these
   counts up for every version. They must equal what the log says about the same files.
3. Delta itself opens one version per checkpoint, the last one before the next checkpoint, and must
   name the same files and rows as step 2. So Delta still reads every checkpoint and nine of ten
   commits, and a fault in our own reader cannot hide.
4. Spark reads the checkpoints themselves, all in one job, and they too must name the same files and
   rows as step 2. Step 3 alone is not enough: if a checkpoint lost a file that a later commit takes
   away, the versions in between are wrong and the last one is right again.

If step 3 or 4 finds a difference, Delta opens every version from that checkpoint to the next one,
so the answer names exactly the wrong versions. A version is wrong if one of its files does not read
or has another number of rows than the log says, or if Delta disagrees or cannot open it.
"""

from __future__ import annotations

import os
import time
from collections.abc import Collection, Iterator, Mapping, Sequence
from pathlib import Path
from typing import Any
from urllib.parse import unquote, urlparse

from common import delta_log

Rows = int | str                        # rows of a file, or why it does not read


def relative_to_table(table: str, path: str) -> str:
    """A path that Spark printed (file:/... or /...), relative to the table's root."""
    p = unquote(urlparse(path).path if path.startswith("file:") else path)
    root = os.path.realpath(table).rstrip("/") + "/"
    real = os.path.realpath(p)
    if not real.startswith(root):
        raise ValueError(f"Spark listed {path}, outside table {table}")
    return real[len(root):]


def stretches(checkpoints: Sequence[int], newest: int) -> list[range]:
    """The versions that Delta builds from the same checkpoint. With checkpoints at 10 and 20 and
    the newest version 24: 0 to 9 (from no checkpoint), 10 to 19, 20 to 24."""
    starts = sorted({0, *(c for c in checkpoints if c <= newest)})
    ends = [*starts[1:], newest + 1]
    return [range(a, b) for a, b in zip(starts, ends, strict=True)]


def checkpoints(table: str) -> list[int]:
    """The versions that have a checkpoint file."""
    log = Path(table) / "_delta_log"
    return sorted({int(f.name[:20]) for f in log.glob("*.checkpoint*.parquet")
                   if f.name[:20].isdigit()})


def rows_of_files(spark: Any, table: str, files: Sequence[str]) -> dict[str, Rows]:
    """Step 1: rows of each file, counted by opening it; or the error. One Spark job for all files.
    Only if that fails, the files are halved until the bad ones stand alone."""
    out: dict[str, Rows] = {f: "FileNotFoundError: the file is gone"
                            for f in files if not (Path(table) / f).is_file()}

    def read(part: Sequence[str]) -> None:
        if not part:
            return
        try:
            out.update(_open_and_count(spark, table, part))
        except Exception as exc:  # noqa: BLE001 (a file that does not read)
            if len(part) == 1:
                out[part[0]] = f"{type(exc).__name__}: {str(exc).strip()[:200]}"
                return
            half = len(part) // 2
            read(part[:half])
            read(part[half:])

    read([f for f in files if f not in out])
    return out


def _open_and_count(spark: Any, table: str, files: Sequence[str]) -> dict[str, Rows]:
    from pyspark.sql import functions as F

    # No column of the table is asked for: Spark opens each file and takes its rows from there.
    df = spark.read.schema("_no_such_column int").parquet(*[f"{table}/{f}" for f in files])
    counted = {relative_to_table(table, r["f"]): int(r["count"]) for r in
               df.select(F.input_file_name().alias("f")).groupBy("f").count().collect()}
    if strange := set(counted) - set(files):
        raise ValueError(f"Spark read files that nobody named: {sorted(strange)[:3]}")
    return {f: counted.get(f, 0) for f in files}                # no row, so no group


def said_by_checkpoints(spark: Any, table: str, versions: Sequence[int]
                        ) -> dict[int, dict[str, int] | None]:
    """Step 4: the files and their rows in each checkpoint; None for one that does not read. A kind
    of checkpoint that keeps its files elsewhere looks empty here: then Delta gives the verdict."""
    from pyspark.sql import functions as F

    out: dict[int, dict[str, int] | None] = {}

    def read(part: Sequence[int]) -> None:
        if not part:
            return
        names = [str(f) for v in part
                 for f in (Path(table) / "_delta_log").glob(f"{v:020d}.checkpoint*.parquet")]
        gone = F.coalesce(F.col("add.deletionVector.cardinality"), F.lit(0))
        try:
            rows = (spark.read.schema("add struct<path string, stats string, "
                                      "deletionVector struct<cardinality bigint>>")
                    .parquet(*names).where("add.path is not null")
                    .select(F.input_file_name().alias("f"), F.col("add.path").alias("path"),
                            (F.coalesce(F.get_json_object("add.stats", "$.numRecords")
                                        .cast("long"), gone) - gone).alias("n")).collect())
        except Exception:  # noqa: BLE001 (a checkpoint that does not read)
            if len(part) == 1:
                out[part[0]] = None
                return
            half = len(part) // 2
            read(part[:half])
            read(part[half:])
            return
        found: dict[int, dict[str, int]] = {v: {} for v in part}
        for r in rows:
            found[int(Path(r["f"]).name[:20])][unquote(r["path"])] = int(r["n"])
        out.update(found)

    read(list(versions))
    return out


def said_by_delta(spark: Any, table: str, version: int) -> tuple[set[str], int]:
    """Step 3: the files and the rows of one version, as Delta reads its log. count() without a
    filter is answered from the log (pinned in slice 6, V1): no data file is opened."""
    df = spark.read.format("delta").option("versionAsOf", version).load(table)
    return {relative_to_table(table, f) for f in df.inputFiles()}, int(df.count())


def problems_by_version(states: Iterator[tuple[int, Mapping[delta_log.FileKey, int]]],
                        rows: Mapping[str, Rows]) -> Iterator[dict[str, Any]]:
    """Step 2: one record per version whose files do not hold what the log says."""
    for version, live in states:
        wrong = [k for k, said in live.items() if rows[k.path] != said + k.deleted]
        if wrong:
            first = rows[wrong[0].path]
            numbers = [rows[k.path] for k in live]
            total = (sum(n for n in numbers if isinstance(n, int)) - sum(k.deleted for k in live)
                     if all(isinstance(n, int) for n in numbers) else first)
            yield {"version": version, "spark": total, "log": sum(live.values()),
                   "files": sorted(k.path for k in wrong)[:3]}


def check(spark: Any, table: str) -> dict[str, Any]:
    """All four steps for one table. `mismatches` has one record per wrong version."""
    clock, seconds = time.monotonic(), {}

    def step(name: str) -> None:
        nonlocal clock
        seconds[name], clock = round(time.monotonic() - clock, 1), time.monotonic()

    commits = delta_log.read_commits(Path(table))
    newest = commits[-1][0]
    files = sorted({k.path for _, live in delta_log.states(commits) for k in live})
    step("log")
    rows = rows_of_files(spark, table, files)
    step("files")
    bad = {r["version"]: r for r in problems_by_version(delta_log.states(commits), rows)}
    parts = stretches(checkpoints(table), newest)
    step("sums")
    kept = said_by_checkpoints(spark, table, [p.start for p in parts if p.start > 0])
    step("checkpoints")
    opened: set[int] = set()

    def open_versions(wanted: Collection[int]) -> set[int]:
        """Delta opens these versions. Returns the wrong ones."""
        wrong = set()
        for version, live in delta_log.states(commits):
            if version not in wanted or version in opened:
                continue
            opened.add(version)
            said = sum(live.values())
            if why := _delta_disagrees(spark, table, version, {k.path for k in live}, said):
                bad.setdefault(version, {"version": version, "spark": why, "log": said})
                bad[version]["delta"] = why
                wrong.add(version)
        return wrong

    differ = {v for v, live in delta_log.states(commits)
              if v in kept and kept[v] != {k.path: n for k, n in live.items()}}
    differ |= open_versions({p[-1] for p in parts})
    open_versions({v for p in parts if differ & set(p) for v in p})
    step("delta")
    found = [bad[v] for v in sorted(bad)]
    return {"versions_checked": len(commits), "files_opened": len(files), "seconds": seconds,
            "checkpoints_read": len(kept), "versions_opened_by_delta": len(opened),
            "mismatches": found[:20], "mismatch_count": len(found)}


def _delta_disagrees(spark: Any, table: str, version: int, ours: set[str], rows: int
                     ) -> str | None:
    """Step 3 for one version: what is wrong, or None."""
    try:
        theirs, said = said_by_delta(spark, table, version)
    except Exception as exc:  # noqa: BLE001 (a version that Delta cannot open)
        return f"{type(exc).__name__}: {str(exc).strip()[:200]}"
    if theirs == ours and said == rows:
        return None
    return (f"Delta names {len(theirs)} files with {said} rows, "
            f"{len(theirs ^ ours)} of them others than the JSON log")
