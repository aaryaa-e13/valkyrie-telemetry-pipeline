"""Thin subprocess wrappers around `docker` / `docker compose` (laptop side).

Every call has a timeout and raises CommandError with the command and its
output, so failures are visible instead of hanging or being swallowed.
"""

from __future__ import annotations

import json
import subprocess
from collections.abc import Sequence
from dataclasses import dataclass

from e2e.catchup import ContainerState, parse_timestamp

COMPOSE = ("docker", "compose")
GOLD_LABEL = "valkyrie.gold.token"            # on gold's container: whose run it belongs to
MAINTENANCE_LABEL = "valkyrie.maintenance.token"
MAINTENANCE_LIMIT_S = 3600


class CommandError(RuntimeError):
    """A docker command failed or timed out."""


class TimedOut(CommandError):
    """The command's client was ended after its time. Its container may still run."""


@dataclass(frozen=True)
class Result:
    """Outcome of a finished command."""

    returncode: int
    stdout: str
    stderr: str


def run(cmd: Sequence[str], *, timeout: float, stream: bool = False) -> Result:
    """Run `cmd`. With stream=True, output goes straight to the terminal.

    Raises:
        CommandError: The command could not be started or timed out.
    """
    try:
        proc = subprocess.run(
            list(cmd), timeout=timeout, text=True,
            capture_output=not stream, check=False,
        )
    except FileNotFoundError as exc:
        raise CommandError(f"cannot run {cmd[0]!r}: {exc}") from exc
    except subprocess.TimeoutExpired as exc:
        raise TimedOut(f"timed out after {timeout:.0f}s: {' '.join(cmd)}") from exc
    return Result(proc.returncode, proc.stdout or "", proc.stderr or "")


def is_missing_container_error(stderr: str) -> bool:
    """True if `docker inspect` failed because the container does not exist.

    Docker versions differ: "Error: No such object: x" vs "error: no such object: x".
    """
    return "no such object" in stderr.lower() or "no such container" in stderr.lower()


def container_state(name: str) -> ContainerState:
    """Return the container's state; exists=False if there is no such container."""
    res = run(["docker", "inspect", "--format", "{{json .State}}", name], timeout=20)
    if res.returncode != 0:
        if is_missing_container_error(res.stderr):
            return ContainerState(exists=False)
        raise CommandError(f"docker inspect {name} failed: {res.stderr.strip()}")
    state = json.loads(res.stdout)
    return ContainerState(
        exists=True,
        status=str(state.get("Status", "unknown")),
        exit_code=state.get("ExitCode"),
        oom_killed=bool(state.get("OOMKilled")),
        started_at=parse_timestamp(_trim_nanos(state.get("StartedAt"))),
    )


def _trim_nanos(value: str | None) -> str | None:
    """Docker prints 9 fractional digits; Python 3.11 parses at most 6."""
    if not value or "." not in value:
        return value
    head, frac = value.split(".", 1)
    digits = "".join(ch for ch in frac if ch.isdigit())
    suffix = frac[len(digits):]
    return f"{head}.{digits[:6]}{suffix}"


def container_logs(name: str, *, tail: int | None = None, since: float | None = None) -> list[str]:
    """Return log lines (stdout and stderr merged). Empty list if unavailable."""
    cmd = ["docker", "logs"]
    if tail is not None:
        cmd += ["--tail", str(tail)]
    if since is not None:
        cmd += ["--since", f"{since:.3f}"]
    res = run([*cmd, name], timeout=30)
    if res.returncode != 0:
        return []
    return (res.stdout + res.stderr).splitlines()


def compose_up_spark() -> Result:
    """Start the streaming job (no-op if it is already running)."""
    return run([*COMPOSE, "--profile", "spark", "up", "-d", "spark"], timeout=300)


def compose_stop_spark() -> Result:
    """Graceful stop: SIGTERM, then up to stop_grace_period (60 s) before SIGKILL."""
    return run([*COMPOSE, "--profile", "spark", "stop", "spark"], timeout=180)


def topic_end_offsets_raw(container: str, topic: str, bootstrap: str = "kafka:29092") -> str:
    """Latest offsets per partition as printed by kafka-get-offsets.sh ("topic:p:offset").

    Raises:
        CommandError: The tool failed (e.g. Kafka down, unknown topic).
    """
    res = run(["docker", "exec", container, "/opt/kafka/bin/kafka-get-offsets.sh",
               "--bootstrap-server", bootstrap, "--topic", topic, "--time", "-1"], timeout=60)
    if res.returncode != 0:
        raise CommandError(f"kafka-get-offsets failed: {(res.stderr or res.stdout).strip()}")
    return res.stdout


def run_simulator(config: str, seed: int, extra: Sequence[str], *, stream: bool) -> Result:
    """Run one simulator container to completion (image built by `make e2e-images`)."""
    cmd = [*COMPOSE, "--profile", "sim", "run", "--rm", "-T", "simulator",
           "--config", config, "--seed", str(seed), *extra]
    return run(cmd, timeout=900, stream=stream)


def run_verify(manifest_rel: str, extra: list[str] | None = None,
               fail_on_duplicates: bool = True) -> Result:
    """Run verify_manifest (bronze + silver) in the read-only spark-tools container."""
    cmd = [*COMPOSE, "--profile", "tools", "run", "--rm", "-T", "spark-tools",
           "python", "-m", "streaming.verify_manifest", "--manifest", f"/app/{manifest_rel}",
           *(["--fail-on-duplicates"] if fail_on_duplicates else []), *(extra or [])]
    return run(cmd, timeout=600)


def run_replay_job(replay_id: str, rules_version: int, reasons: Sequence[str]) -> Result:
    """Run streaming.replay in the read-write spark-batch container (D3.8)."""
    cmd = [*COMPOSE, "--profile", "batch", "run", "--rm", "-T", "spark-batch",
           "python", "-m", "streaming.replay", "--replay-id", replay_id,
           "--rules-version", str(rules_version), "--reasons", ",".join(reasons)]
    return run(cmd, timeout=1200)


def run_gold_job(token: str) -> Result:
    """Run streaming.gold in the spark-gold container (./data read-only, gold read-write;
    slice 4, D3.9). The label says whose container it is (D7.4b)."""
    cmd = [*COMPOSE, "--profile", "batch", "run", "--rm", "-T", "--label", f"{GOLD_LABEL}={token}",
           "spark-gold", "python", "-m", "streaming.gold", "--token", token]
    return run(cmd, timeout=1200)


def stop_gold_job(token: str, grace_s: int = 30) -> bool:
    """Stop the container of exactly this gold run (D7.4b)."""
    return stop_labelled(GOLD_LABEL, token, grace_s)


def stop_maintenance_job(token: str, grace_s: int = 30) -> bool:
    """Stop the container of exactly this maintenance run (D10.5)."""
    return stop_labelled(MAINTENANCE_LABEL, token, grace_s)


def stop_labelled(label: str, token: str, grace_s: int) -> bool:
    """Stop the container with this label, and wait until it is gone. False if there is none.
    Also one that was made but never started: its client died in between."""
    found = run(["docker", "ps", "-aq", "--filter", f"label={label}={token}"], timeout=30)
    if found.returncode != 0:
        raise CommandError(f"docker ps failed: {found.stderr.strip()}")
    for container in found.stdout.split():
        run(["docker", "stop", "-t", str(grace_s), container], timeout=grace_s + 30)
        run(["docker", "rm", "-f", container], timeout=30)      # gone already, as a rule (--rm)
    left = run(["docker", "ps", "-aq", "--filter", f"label={label}={token}"], timeout=30)
    if left.returncode != 0 or left.stdout.split():
        raise CommandError(f"the container of {token} does not stop: {left.stdout.split()}")
    return bool(found.stdout.split())


def service_running(service: str, project: str = "valkyrie") -> bool:
    """True if any running container belongs to this compose service (any name: `compose
    run` gives `<project>-<service>-run-<id>`, smoke-faults `valkyrie-fault-*`; both carry
    the service label, pinned in slice 5 step 1)."""
    res = run(["docker", "ps", "--filter", f"label=com.docker.compose.project={project}",
               "--filter", f"label=com.docker.compose.service={service}",
               "--filter", "status=running", "--format", "{{.Names}}"], timeout=30)
    if res.returncode != 0:
        raise CommandError(f"docker ps failed: {res.stderr.strip()}")
    return bool(res.stdout.split())


def run_maintenance_job(op: str, tables: Sequence[str], lake: str, token: str,
                        retain_hours: int, allowed: str | None = None) -> Result:
    """Run streaming.maintenance in the read-write spark-batch container (slice 6a);
    `allowed` is the real VACUUM's checked list (a path inside the container). The label says
    whose container it is."""
    cmd = [*COMPOSE, "--profile", "batch", "run", "--rm", "-T",
           "--label", f"{MAINTENANCE_LABEL}={token}", "spark-batch",
           "python", "-m", "streaming.maintenance", "--op", op, "--lake", lake,
           "--token", token, "--retain-hours", str(retain_hours)]
    if tables:
        cmd += ["--tables", ",".join(tables)]
    if allowed:
        cmd += ["--allowed", allowed]
    return run(cmd, timeout=MAINTENANCE_LIMIT_S)
