"""The schema registry: a small client, and `python -m common.registry` for the Makefile (D5.3).

    register --topic game-events [--versions 1,2]    puts git's schemas in, oldest first. A second
                                                     time it changes nothing
    show     --topic game-events                     which number means which version

The rule for later versions is FULL_TRANSITIVE: every version can read what every other one wrote,
because v1 and v2 lie mixed in one topic for as long as Kafka keeps them. The registry refuses a
schema that breaks it. Only this command registers a schema. The simulator never does: a producer
that registers whatever it sends would make the rule worthless.

Exit codes: 0 done, 1 no answer, 2 refused.
"""

from __future__ import annotations

import argparse
import json
import os
import sys
import urllib.error
import urllib.request
from dataclasses import dataclass
from typing import Any

from common import avro_wire

URL_VAR = "SCHEMA_REGISTRY_URL"
DEFAULT_URL = "http://localhost:8081"
RULE = "FULL_TRANSITIVE"
JSON_TYPE = "application/vnd.schemaregistry.v1+json"
NO_SUBJECT, NO_SCHEMA = 40401, 40403


class RegistryUnavailable(Exception):
    """No answer. The next try may work."""


class RegistryRefused(Exception):
    """An answer that says no: `status` is HTTP's, `code` the registry's own."""

    def __init__(self, status: int, code: int | None, message: str) -> None:
        super().__init__(f"the registry says no ({status}, {code}): {message}")
        self.status, self.code = status, code


@dataclass(frozen=True)
class Registered:
    """One schema as the registry has it."""

    number: int                 # what a message carries
    version: int                # 1, 2, ... within its subject
    schema: str

    @property
    def fingerprint(self) -> str:
        return avro_wire.fingerprint(self.schema)


class Registry:
    def __init__(self, url: str, timeout_s: float = 5.0) -> None:
        self.url, self.timeout_s = url.rstrip("/"), timeout_s

    def _ask(self, method: str, path: str, body: dict[str, Any] | None = None) -> Any:
        request = urllib.request.Request(
            self.url + path, method=method, headers={"Content-Type": JSON_TYPE},
            data=None if body is None else json.dumps(body).encode())
        try:
            with urllib.request.urlopen(request, timeout=self.timeout_s) as answer:
                return json.load(answer)
        except urllib.error.HTTPError as exc:
            text = exc.read().decode("utf-8", "replace")
            try:
                said = json.loads(text)
                code, message = said.get("error_code"), str(said.get("message"))
            except (ValueError, AttributeError):
                code, message = None, text
            if exc.code >= 500:
                raise RegistryUnavailable(f"{exc.code}: {message[:300]}") from exc
            raise RegistryRefused(exc.code, code, message[:600]) from exc
        except (OSError, ValueError) as exc:                     # URLError is an OSError
            raise RegistryUnavailable(f"{self.url}: {exc}") from exc

    def all(self, subject: str) -> list[Registered]:
        """Every version of the subject, oldest first; [] if the registry does not know it."""
        try:
            versions = self._ask("GET", f"/subjects/{subject}/versions")
        except RegistryRefused as exc:
            if exc.code == NO_SUBJECT:
                return []
            raise
        found = [self._ask("GET", f"/subjects/{subject}/versions/{v}") for v in sorted(versions)]
        return [Registered(int(f["id"]), int(f["version"]), f["schema"]) for f in found]

    def find(self, subject: str, schema: str) -> Registered | None:
        """This schema, if it is registered. Registers nothing."""
        try:
            found = self._ask("POST", f"/subjects/{subject}", {"schema": schema})
        except RegistryRefused as exc:
            if exc.code in (NO_SUBJECT, NO_SCHEMA):
                return None
            raise
        return Registered(int(found["id"]), int(found["version"]), found["schema"])

    def register(self, subject: str, schema: str) -> int:
        """Its number. The same schema again gets the same one. RegistryRefused: it breaks RULE."""
        return int(self._ask("POST", f"/subjects/{subject}/versions", {"schema": schema})["id"])

    def set_rule(self, subject: str, rule: str = RULE) -> None:
        self._ask("PUT", f"/config/{subject}", {"compatibility": rule})

    def rule(self, subject: str) -> str:
        found = self._ask("GET", f"/config/{subject}?defaultToGlobal=true")
        return str(found["compatibilityLevel"])


def register_ours(registry: Registry, topic: str, versions: list[int]) -> list[Registered]:
    """The rule first, then git's schemas; and what the registry has must be what git has."""
    subject = avro_wire.subject(topic)
    registry.set_rule(subject)
    for v in versions:
        registry.register(subject, avro_wire.schema_text(v))
    found = registry.all(subject)
    known = {r.fingerprint for r in found}
    if missing := [v for v in versions
                   if avro_wire.fingerprint(avro_wire.schema_text(v)) not in known]:
        raise RegistryRefused(200, None, f"it took {missing}, but gives back another schema")
    return found


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description=(__doc__ or "").splitlines()[0])
    p.add_argument("step", choices=["register", "show"])
    p.add_argument("--topic", default=os.environ.get("TOPIC_NAME") or "game-events")
    p.add_argument("--url", default=os.environ.get(URL_VAR) or DEFAULT_URL)
    p.add_argument("--versions", default=",".join(map(str, avro_wire.versions())))
    a = p.parse_args(argv)
    registry, subject = Registry(a.url), avro_wire.subject(a.topic)
    try:
        if a.step == "register":
            register_ours(registry, a.topic, [int(v) for v in a.versions.split(",")])
        found = registry.all(subject)
        rule = registry.rule(subject)
    except RegistryUnavailable as exc:
        print(f"registry: no answer: {exc}", file=sys.stderr)
        return 1
    except RegistryRefused as exc:
        print(f"registry: refused: {exc}", file=sys.stderr)
        return 2
    ours = {avro_wire.fingerprint(avro_wire.schema_text(v)): v for v in avro_wire.versions()}
    for r in found:
        git = ours.get(r.fingerprint)
        print(f"{subject}: number {r.number} = version {r.version}, "
              f"{f'game_event_v{git}.avsc' if git else 'not one of ours'}")
    print(f"{subject}: {len(found)} schemas, rule {rule}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
