"""The exporter's process: python -m monitoring.exporter.main

Settings come from the environment (docker-compose.yml, profile `monitoring`):
    VALKYRIE_DATA         the lake's folder, mounted read-only          /data
    VALKYRIE_HOST_FILE    what the sampler writes                       /host/host.json
    KAFKA_BOOTSTRAP_SERVERS, TOPIC_NAME
    EXPORTER_PG_HOST, EXPORTER_PG_PORT, EXPORTER_PG_DB, EXPORTER_PG_USER
    EXPORTER_PG_PASSWORD_FILE    the password of a login that may only read
    EXPORTER_PORT         9108
"""

from __future__ import annotations

import logging
import os
import signal
import threading
from collections.abc import Mapping
from pathlib import Path
from typing import Any

from prometheus_client import CollectorRegistry, start_http_server

from common.logging_setup import setup_logging
from monitoring.exporter.collect import Collector
from monitoring.exporter.sources import GoldRuns, Host, Job, Kafka, Lake, Warehouse

log = logging.getLogger("monitoring.exporter")


def postgres(env: Mapping[str, str]) -> dict[str, Any]:
    password = Path(env.get("EXPORTER_PG_PASSWORD_FILE", "/run/secrets/exporter_pg"))
    return {"host": env.get("EXPORTER_PG_HOST", "postgres"),
            "port": int(env.get("EXPORTER_PG_PORT", "5432")),
            "dbname": env.get("EXPORTER_PG_DB", "warehouse"),
            "user": env.get("EXPORTER_PG_USER", "monitor"),
            "password": password.read_text(encoding="utf-8").strip()}


def collector(env: Mapping[str, str]) -> Collector:
    data = Path(env.get("VALKYRIE_DATA", "/data"))
    kafka = Kafka(env.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:29092"),
                  env.get("TOPIC_NAME", "game-events"))
    gold = GoldRuns(data / "lake")
    # Kafka before the job, gold before the warehouse: the second one uses the first one's answer.
    return Collector([kafka, Job(data / "status", data / "lake/bronze/game_events", kafka),
                      Lake(data / "lake"), gold, Warehouse(postgres(env), gold),
                      Host(Path(env.get("VALKYRIE_HOST_FILE", "/host/host.json")))])


def main() -> int:
    setup_logging(os.environ.get("LOG_LEVEL", "INFO"), "exporter")
    registry = CollectorRegistry()
    registry.register(collector(os.environ))
    port = int(os.environ.get("EXPORTER_PORT", "9108"))
    server, _ = start_http_server(port, registry=registry)
    log.info("exporter answers", extra={"fields": {"port": port}})
    ends = threading.Event()
    for name in (signal.SIGTERM, signal.SIGINT):
        signal.signal(name, lambda *_: ends.set())
    ends.wait()
    server.shutdown()
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
