"""Configuration for the streaming jobs (bronze and silver), env vars only.

All settings have safe defaults for the Docker Compose setup; override with
environment variables, e.g. TRIGGER_INTERVAL="30 seconds".
"""

from __future__ import annotations

import os
from collections.abc import Mapping
from dataclasses import dataclass
from pathlib import Path

from streaming.topic_guard import CHECK_OFF_VAR

_TRUE = {"1", "true", "yes"}


@dataclass(frozen=True)
class BronzeJobConfig:
    """Settings for streaming.bronze."""

    bootstrap_servers: str = "kafka:29092"
    topic: str = "game-events"
    # Asked once per start for the numbers in Avro messages (streaming/known_schemas.py); "" = no
    # registry. Without an answer it goes on with the schemas it knows; it refuses if it knows none.
    registry_url: str = ""
    starting_offsets: str = "earliest"     # only used when no checkpoint exists
    max_offsets_per_trigger: int = 50_000  # upper bound on rows per micro-batch
    fail_on_data_loss: bool = True         # stop if Kafka deleted unread data
    table_path: str = "/data/lake/bronze/game_events"
    checkpoint_path: str = "/data/checkpoints/bronze"
    status_path: str = "/data/status/bronze.json"  # "" disables the status file
    trigger_interval: str = "10 seconds"
    query_name: str = "bronze"
    # Start even if the table has data but the checkpoint is missing/empty. This
    # re-reads the topic from `starting_offsets` and appends every message again
    # (see the checkpoint-reset guard in streaming/bronze.py, DECISIONS D2.2).
    allow_rebuild: bool = False
    # TEST ONLY: let a recreated topic through (streaming/topic_guard.py refuses this for a
    # checkpoint outside the scratch folder; no compose file may set it).
    topic_id_check_off: bool = False
    log_level: str = "INFO"

    def __post_init__(self) -> None:
        if self.max_offsets_per_trigger <= 0:
            raise ValueError("max_offsets_per_trigger must be > 0")
        if self.starting_offsets not in {"earliest", "latest"}:
            raise ValueError("starting_offsets must be 'earliest' or 'latest'")
        if not self.table_path or not self.checkpoint_path:
            raise ValueError("table_path and checkpoint_path are required")

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> BronzeJobConfig:
        """Build config from environment variables (unset/empty = default)."""
        env = os.environ if env is None else env

        def get(name: str, default: str) -> str:
            value = env.get(name, "")
            return value if value != "" else default

        d = cls()
        return cls(
            bootstrap_servers=get("KAFKA_BOOTSTRAP_SERVERS", d.bootstrap_servers),
            topic=get("TOPIC_NAME", d.topic),
            registry_url=get("SCHEMA_REGISTRY_URL", d.registry_url),
            starting_offsets=get("STARTING_OFFSETS", d.starting_offsets),
            max_offsets_per_trigger=int(
                get("MAX_OFFSETS_PER_TRIGGER", str(d.max_offsets_per_trigger))
            ),
            fail_on_data_loss=get("FAIL_ON_DATA_LOSS", str(d.fail_on_data_loss)).lower()
            in _TRUE,
            table_path=get("BRONZE_PATH", d.table_path),
            checkpoint_path=get("BRONZE_CHECKPOINT_PATH", d.checkpoint_path),
            # Not via get(): an explicitly empty STATUS_PATH means "disabled".
            status_path=env.get("STATUS_PATH", d.status_path),
            trigger_interval=get("TRIGGER_INTERVAL", d.trigger_interval),
            query_name=get("QUERY_NAME", d.query_name),
            allow_rebuild=get("BRONZE_ALLOW_REBUILD", "0").lower() in _TRUE,
            topic_id_check_off=env.get(CHECK_OFF_VAR) == "1",
            log_level=get("LOG_LEVEL", d.log_level),
        )


@dataclass(frozen=True)
class SilverJobConfig:
    """Settings for the silver job: bronze Delta -> deduplicated silver Delta (D2.3)."""

    bronze_path: str = "/data/lake/bronze/game_events"
    table_path: str = "/data/lake/silver/game_events"
    control_path: str = "/data/lake/_control/silver_batches"
    late_path: str = "/data/lake/silver/late_events"
    checkpoint_path: str = "/data/checkpoints/silver"
    status_path: str = "/data/status/silver.json"  # "" disables the status file
    trigger_interval: str = "10 seconds"
    query_name: str = "silver"
    # MERGE bounds = [min event_date - H, max event_date + H] of the batch. A
    # re-stamped duplicate more than H days from its first copy is inserted
    # twice, by design (parent plan D2); verify reports when that can happen.
    dedupe_horizon_days: int = 7
    # Event-time watermark W in seconds (DECISIONS D2.4): a keyed row is late iff
    # event_time <= max(clamped event_time of earlier batches of this query) - W.
    # Fixed per query id: start-up refuses a W that differs from the recorded one.
    watermark_delay_s: int = 60
    # Bronze files per silver micro-batch. 1000 is Delta's own default when no
    # limit is set; it is written down here so the cap is explicit (slice 4, C3)
    # and tests can use a small one. It also caps the initial snapshot.
    max_files_per_trigger: int = 1000
    # Bytes of bronze files per silver micro-batch, 32 MiB (D10.8). 1000 files are no limit
    # while bronze catches up: its files are large then, and a batch grew until a join no
    # longer fitted into memory. Delta stops at the first file that reaches the limit, so a
    # batch can be larger by one file. It caps the initial snapshot too.
    max_bytes_per_trigger: int = 32 * 1024 * 1024
    # Phase 3 (D3.x). Empty = a sibling folder of the late / control table, so a config
    # that only sets the Phase 2 paths (tests, tools) can never touch the live lake:
    #   dead letter  <parent of late_path>/dead_letter
    #   resolutions  <parent of control_path>/dlq_resolutions
    #   replays      <parent of control_path>/replays   (written by replay, slice 3)
    dlq_path: str = ""
    resolutions_path: str = ""
    replays_path: str = ""
    # The writer lease file (streaming/lease.py, D3.8). Empty = <parent of control_path>/
    # writer.lease. While it exists the job refuses to start (a replay is writing).
    lease_path: str = ""
    # Quality rules version (streaming/gates.py). Fixed while a batch is in flight.
    rules_version: int = 1
    # Start although the silver checkpoint and silver/control tables disagree
    # (streaming/silver.py, DECISIONS D2.3). A reset silver checkpoint alone
    # needs no override: rebuilding silver from bronze is idempotent.
    allow_rebuild: bool = False

    def __post_init__(self) -> None:
        if self.dedupe_horizon_days < 0:
            raise ValueError("dedupe_horizon_days must be >= 0")
        if isinstance(self.watermark_delay_s, bool) or self.watermark_delay_s < 1:
            raise ValueError("watermark_delay_s must be an integer >= 1")
        if self.max_files_per_trigger < 1:
            raise ValueError("max_files_per_trigger must be >= 1")
        if self.max_bytes_per_trigger < 1:
            raise ValueError("max_bytes_per_trigger must be >= 1")
        from streaming.gates import RULES_VERSIONS

        if not self.dlq_path:
            object.__setattr__(self, "dlq_path",
                               str(Path(self.late_path).parent / "dead_letter"))
        if not self.resolutions_path:
            object.__setattr__(self, "resolutions_path",
                               str(Path(self.control_path).parent / "dlq_resolutions"))
        if not self.replays_path:
            object.__setattr__(self, "replays_path",
                               str(Path(self.control_path).parent / "replays"))
        if not self.lease_path:
            from streaming.lease import default_path

            object.__setattr__(self, "lease_path", str(default_path(self.control_path)))
        if isinstance(self.rules_version, bool) or self.rules_version not in RULES_VERSIONS:
            raise ValueError(f"rules_version must be one of {list(RULES_VERSIONS)}, "
                             f"got {self.rules_version!r}")
        paths = {self.bronze_path, self.table_path, self.control_path, self.checkpoint_path,
                 self.late_path, self.dlq_path, self.resolutions_path, self.replays_path}
        if "" in paths or len(paths) != 8:
            raise ValueError("bronze, silver, late, dead-letter, resolutions, replays, "
                             "control and checkpoint paths must be set and distinct")

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> SilverJobConfig:
        """Build config from environment variables (unset/empty = default)."""
        env = os.environ if env is None else env

        def get(name: str, default: str) -> str:
            value = env.get(name, "")
            return value if value != "" else default

        d = cls()
        return cls(
            bronze_path=get("BRONZE_PATH", d.bronze_path),
            table_path=get("SILVER_PATH", d.table_path),
            control_path=get("SILVER_CONTROL_PATH", d.control_path),
            late_path=get("SILVER_LATE_PATH", d.late_path),
            checkpoint_path=get("SILVER_CHECKPOINT_PATH", d.checkpoint_path),
            status_path=env.get("SILVER_STATUS_PATH", d.status_path),
            trigger_interval=get("TRIGGER_INTERVAL", d.trigger_interval),
            query_name=get("SILVER_QUERY_NAME", d.query_name),
            dedupe_horizon_days=int(get("DEDUPE_HORIZON_DAYS", str(d.dedupe_horizon_days))),
            watermark_delay_s=int(get("WATERMARK_DELAY_S", str(d.watermark_delay_s))),
            max_files_per_trigger=int(get("SILVER_MAX_FILES_PER_TRIGGER",
                                          str(d.max_files_per_trigger))),
            max_bytes_per_trigger=int(get("SILVER_MAX_BYTES_PER_TRIGGER",
                                          str(d.max_bytes_per_trigger))),
            allow_rebuild=get("SILVER_ALLOW_REBUILD", "0").lower() in _TRUE,
            dlq_path=get("SILVER_DLQ_PATH", ""),
            resolutions_path=get("DLQ_RESOLUTIONS_PATH", ""),
            replays_path=get("REPLAYS_PATH", ""),
            lease_path=get("WRITER_LEASE_PATH", ""),
            rules_version=int(get("QUALITY_RULES_VERSION", str(d.rules_version))),
        )



@dataclass(frozen=True)
class GoldJobConfig:
    """The gold batch job (Phase 3 slice 4, D3.9): the silver paths it reads plus gold's.

    Empty paths are derived from the silver control table, so a config that only sets
    the silver paths (tests, tools) never touches the live lake:
        gold tables   <parent of parent of control_path>/gold/{match_results,
                      champion_patch_stats,_runs}       (live: /data/lake/gold/...)
        gold lease    <parent of control_path>/gold.lease (live: /data/lake/_control/)
    """

    silver: SilverJobConfig = SilverJobConfig()
    gold_path: str = ""
    gold_lease_path: str = ""

    def __post_init__(self) -> None:
        control = Path(self.silver.control_path)
        if not self.gold_path:
            object.__setattr__(self, "gold_path", str(control.parent.parent / "gold"))
        if not self.gold_lease_path:
            object.__setattr__(self, "gold_lease_path", str(control.parent / "gold.lease"))
        if self.gold_lease_path == self.silver.lease_path:
            raise ValueError("the gold lease must not be the writer lease")

    @property
    def match_results_path(self) -> str:
        return str(Path(self.gold_path) / "match_results")

    @property
    def champion_patch_stats_path(self) -> str:
        return str(Path(self.gold_path) / "champion_patch_stats")

    @property
    def runs_path(self) -> str:
        return str(Path(self.gold_path) / "_runs")

    @classmethod
    def from_env(cls, env: Mapping[str, str] | None = None) -> GoldJobConfig:
        env = os.environ if env is None else env
        return cls(SilverJobConfig.from_env(env), env.get("GOLD_PATH", ""),
                   env.get("GOLD_LEASE_PATH", ""))

SNAPSHOT_PARTITIONS_ENV = "DELTA_SNAPSHOT_PARTITIONS"
NMT_ENV = "SPARK_NMT"


def delta_snapshot_partitions_from_env(env: Mapping[str, str] | None = None) -> int | None:
    """`spark.databricks.delta.snapshotPartitions` for the streaming job, or None.

    None (unset or empty) leaves Delta's default (50). Measured in the slice 3
    follow-up (DECISIONS D2.3): on this laptop 4 halves a small silver batch,
    because every Delta snapshot rebuild otherwise runs ~50 tasks on 4 cores.

    Raises:
        ValueError: the value is not an integer >= 1.
    """
    env = os.environ if env is None else env
    raw = env.get(SNAPSHOT_PARTITIONS_ENV, "").strip()
    if raw == "":
        return None
    try:
        value = int(raw)
    except ValueError:
        raise ValueError(f"{SNAPSHOT_PARTITIONS_ENV} must be an integer >= 1, got {raw!r}") \
            from None
    if value < 1:
        raise ValueError(f"{SNAPSHOT_PARTITIONS_ENV} must be an integer >= 1, got {value}")
    return value


def nmt_java_options_from_env(env: Mapping[str, str] | None = None) -> str:
    """`spark.driver.extraJavaOptions` for JVM Native Memory Tracking, or "" (off).

    SPARK_NMT=summary (`make ... NMT=1`) makes the JVM count its own memory outside the
    heap, so `jcmd VM.native_memory summary` can say where it goes (e2e/nmt.py, DECISIONS
    D4.6). Off by default, because the counting itself costs memory. It must be on the
    JVM's command line from the start: it cannot be turned on later.

    Raises:
        ValueError: any value but "summary" ("detail" costs more and is not offered).
    """
    env = os.environ if env is None else env
    raw = env.get(NMT_ENV, "").strip()
    if raw == "":
        return ""
    if raw != "summary":
        raise ValueError(f"{NMT_ENV} must be empty (off) or 'summary', got {raw!r}")
    return "-XX:NativeMemoryTracking=summary"
