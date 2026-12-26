"""Every port of every service is open on this laptop only (D5.1): neither Kafka nor Spark's page
asks anybody for a password."""

from __future__ import annotations

from pathlib import Path

import yaml

ROOT = Path(__file__).resolve().parents[2]


def test_every_port_is_bound_to_this_laptop() -> None:
    ports = {}
    for file in sorted(ROOT.glob("docker-compose*.yml")):
        for name, service in yaml.safe_load(file.read_text(encoding="utf-8"))["services"].items():
            for port in service.get("ports", []):
                ports[f"{file.name} {name} {port}"] = str(port).startswith("127.0.0.1:")
    assert len(ports) >= 7 and [p for p, bound in ports.items() if not bound] == []
