"""Asks every source at each scrape. One that fails is named, and the others are still served."""

from __future__ import annotations

import logging
import time
from collections.abc import Iterable, Iterator
from typing import Any, Protocol

from prometheus_client.core import Metric

from common.delta_log import DeltaLogError
from monitoring.exporter.sources import SourceError, gauge

log = logging.getLogger("monitoring.exporter")


class Source(Protocol):
    name: str

    def collect(self) -> Iterable[Metric]: ...


class Collector:
    """For prometheus_client's registry. Metrics of the same name from two sources become one."""

    def __init__(self, sources: list[Source]) -> None:
        self._sources, self._said = sources, dict[str, str]()

    def describe(self) -> list[Metric]:
        return []                                         # do not ask the sources at the start

    def collect(self) -> Iterator[Metric]:
        begun, up, found = time.monotonic(), {}, dict[str, Metric]()
        for source in self._sources:
            name, why = source.name, ""
            try:
                for metric in source.collect():
                    if metric.name in found:
                        found[metric.name].samples.extend(metric.samples)
                    else:
                        found[metric.name] = metric
            except (SourceError, DeltaLogError, OSError) as exc:
                why = str(exc)
            except Exception as exc:  # noqa: BLE001  one source must never silence the others
                why = f"{type(exc).__name__}: {exc}"
                log.exception("source %s broke", name)
            up[(name,)] = 0.0 if why else 1.0
            self._say(name, why)
        yield from found.values()
        yield gauge("source_up", "1: this source of the exporter gives its numbers", up,
                    ("source",))
        yield gauge("scrape_seconds", "How long the exporter needed for this answer",
                    time.monotonic() - begun)

    def _say(self, name: str, why: str) -> None:
        """Once per change, not at every scrape."""
        kind: Any = why.split(":")[0]
        if self._said.get(name, "") != kind:
            (log.warning if why else log.info)("source %s: %s", name, why or "well again")
        self._said[name] = kind
