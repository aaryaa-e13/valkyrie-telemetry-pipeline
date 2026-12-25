"""Makes tests/fixtures/warehouse_lake once, with Spark and the job's own table code (D6.1).

Not a test. Run by hand in the Spark image, without a network and without ./data:

    docker run --rm --network none --hostname localhost -e SPARK_LOCAL_IP=127.0.0.1 \
        -v "$PWD":/app:ro -v <empty folder>:/out \
        valkyrie-spark:dev python tests/warehouse/make_fixture.py /out

Silver and late are created with Phase 2's columns, then upgraded by the job's own function,
as on the live lake. After each cut the real gold job runs, so gold/_runs, match_results and
champion_patch_stats are Spark's own; the script stops unless they equal the hand-written
tables. Only the tables that the warehouse reads are copied to /out, without Hadoop's .crc files.
"""

from __future__ import annotations

import shutil
import sys
import tempfile
from pathlib import Path
from typing import Any

from pyspark.sql import DataFrame, SparkSession

from common.delta_log import current_version
from streaming import gold as gd
from streaming import silver as sv
from streaming.bronze import bronze_schema, ensure_bronze_table
from streaming.config import GoldJobConfig, SilverJobConfig
from streaming.spark_session import build_spark
from tests.spark.silver_helpers import KAFKA_SCHEMA
from tests.warehouse import fixture_rows as fx

KEEP = ("silver/game_events", "silver/late_events", "gold/_runs", "gold/match_results",
        "gold/champion_patch_stats")
CONTROL = ("silver_query_id string, batch_id long, rules_version int, silver_version long, "
           "late_version long, dlq_version long, resolutions_version long")


def append(spark: SparkSession, path: str, rows: list[dict[str, Any]]) -> None:
    schema = spark.read.format("delta").load(path).schema
    df: DataFrame = spark.createDataFrame(          # assists: Phase 5, no row of ours has it
        [tuple(None if f.name == "assists" else r[f.name] for f in schema.fields) for r in rows],
        schema)
    df.coalesce(1).write.format("delta").mode("append").save(path)


def rows_of(spark: SparkSession, path: str, key: tuple[str, ...]) -> list[dict[str, Any]]:
    rows = [r.asDict() for r in spark.read.format("delta").load(path).collect()]
    return sorted(rows, key=lambda r: tuple(str(r[k]) for k in key))


def expected(rows: list[dict[str, Any]], key: tuple[str, ...]) -> list[dict[str, Any]]:
    naive = [{k: v.replace(tzinfo=None) if hasattr(v, "tzinfo") else v for k, v in r.items()}
             for r in rows]
    return sorted(naive, key=lambda r: tuple(str(r[k]) for k in key))


def main(out: str) -> None:
    spark = build_spark("fixture", "local[2]", "1g", shuffle_partitions=1,
                        delta_snapshot_partitions=2)
    spark.sparkContext.setLogLevel("ERROR")
    lake = Path(tempfile.mkdtemp()) / "lake"
    cfg = SilverJobConfig(
        bronze_path=str(lake / "bronze"), table_path=str(lake / "silver/game_events"),
        late_path=str(lake / "silver/late_events"), checkpoint_path=str(lake / "cp"),
        control_path=str(lake / "_control/silver_batches"), status_path="")
    gold = GoldJobConfig(cfg)
    empty = spark.createDataFrame([], KAFKA_SCHEMA)
    ensure_bronze_table(spark, cfg.bronze_path, bronze_schema(empty))
    base = sv._base_silver_schema(spark.read.format("delta").load(cfg.bronze_path))
    sv._ensure_table(spark, cfg.table_path, base, sv.PARTITION_COLUMN, "silver")

    offset = {id(x): i for i, x in enumerate(fx.ROWS_AT[3])}
    paths = {"silver": cfg.table_path, "late": cfg.late_path}

    def write(rows: list[dict[str, Any]]) -> None:
        for source, path in paths.items():
            part = [fx.lake_row(x, offset[id(x)]) for x in rows if x["source"] == source]
            if part:
                append(spark, path, part)

    def cut(n: int) -> None:
        v = [current_version(p) for p in (cfg.table_path, cfg.late_path, cfg.dlq_path,
                                          cfg.resolutions_path)]
        spark.createDataFrame([("fixture", n, 1, *v)], CONTROL).coalesce(1).write \
            .format("delta").mode("append").save(cfg.control_path)
        done = gd.run_gold(spark, gold, None)
        if n in fx.EXPECTED_MATCHES_AT:
            k1, k2 = ("match_id",), ("champion_id", "patch_version")
            assert rows_of(spark, gold.match_results_path, k1) == expected(
                fx.EXPECTED_MATCHES_AT[n], k1), f"match_results at cut {n}"
            assert rows_of(spark, gold.champion_patch_stats_path, k2) == expected(
                fx.EXPECTED_STATS_AT[n], k2), f"champion_patch_stats at cut {n}"
        print(f"cut {n}: {done['cut']} run {done['run_id']} counts {done['counts']}", flush=True)

    write(fx.LEGACY_ROWS)                          # files without Phase 3's three columns
    sv.ensure_silver_tables(spark, cfg)            # the job's own upgrade adds them
    write(fx.CUT1_ROWS)
    cut(1)
    write(fx.CUT2_ROWS)
    cut(2)
    m = spark.sql(f"OPTIMIZE delta.`{cfg.table_path}`").first()["metrics"]
    print(f"OPTIMIZE: {m['numFilesAdded']} files added, {m['numFilesRemoved']} removed")
    write(fx.CUT3_ROWS)
    cut(3)
    spark.stop()
    for rel in KEEP:
        shutil.copytree(lake / rel, Path(out) / rel,
                        ignore=shutil.ignore_patterns("*.crc", "_staged_commits"))


if __name__ == "__main__":
    main(sys.argv[1])
