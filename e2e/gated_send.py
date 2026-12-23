"""Drive a two-phase simulator run from an e2e harness (Phase 4 slice 5b, D4.5).

`python -m simulator.main ... --two-phase` sends the first message of every bad-copy pair,
prints one `PHASE1 {...}` line on stdout and waits for one line on stdin (see
simulator/main.py). This module starts that run in the simulator container with stdin and
stdout as pipes, so the harness can:

    1. `wait_phase1()`  read the PHASE1 line (how many messages, which event ids, unacked);
    2. let the job decide those messages (the harness waits for silver and checks the DLQ
       or silver), and do anything else the scenario needs (stop the job, other sends);
    3. `release()`      send `go`: the simulator sends the rest and writes its manifest;
       or `abort()`     send `stop`: it ends as interrupted (exit 130);
    4. `finish()`       wait for the exit code and load the manifest it wrote.

A reader thread keeps every output line (`lines`), so nothing blocks on a full pipe.
"""

from __future__ import annotations

import contextlib
import json
import queue
import subprocess
import threading
import time
from collections.abc import Sequence
from pathlib import Path
from typing import Any

from common.manifest_reader import Manifest, ManifestError, load_manifest
from e2e.docker_ops import COMPOSE

PHASE1_PREFIX = "PHASE1 "          # simulator.main.PHASE1_PREFIX (not imported: no Kafka dep)
GO, STOP = "go", "stop"


class GatedSendError(RuntimeError):
    """The two-phase run did not do what the harness needs (setup failure, exit 2)."""


def simulator_cmd(config: str, seed: int, extra: Sequence[str]) -> list[str]:
    """The `docker compose run` command of a two-phase simulator run (stdin kept open)."""
    return [*COMPOSE, "--profile", "sim", "run", "--rm", "-T", "simulator",
            "--config", config, "--seed", str(seed), *extra, "--two-phase"]


def parse_phase1(line: str) -> dict[str, Any] | None:
    """The PHASE1 line's JSON, or None when the line is something else."""
    if not line.startswith(PHASE1_PREFIX):
        return None
    info = json.loads(line[len(PHASE1_PREFIX):])
    if not isinstance(info, dict) or not {"messages", "event_ids", "unacked"} <= set(info):
        raise GatedSendError(f"malformed PHASE1 line: {line!r}")
    return info


class GatedSend:
    """One two-phase simulator run in the background."""

    def __init__(self, config: str, seed: int, extra: Sequence[str], manifest_dir: Path,
                 cmd: Sequence[str] | None = None) -> None:
        self.seed, self.manifest_dir = seed, manifest_dir
        self._before = set(manifest_dir.glob(f"run_*_seed{seed}.json"))
        self.lines: list[str] = []
        self._q: queue.Queue[str | None] = queue.Queue()
        self.proc = subprocess.Popen(
            list(cmd or simulator_cmd(config, seed, extra)), stdin=subprocess.PIPE,
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True, bufsize=1)
        self._reader = threading.Thread(target=self._read, daemon=True)
        self._reader.start()
        self.phase1: dict[str, Any] | None = None

    def _read(self) -> None:
        assert self.proc.stdout is not None
        for line in self.proc.stdout:
            line = line.rstrip("\n")
            self.lines.append(line)
            self._q.put(line)
        self._q.put(None)

    def wait_phase1(self, timeout: float = 300.0) -> dict[str, Any]:
        """Block until the PHASE1 line (GatedSendError if the run ends or times out)."""
        deadline = time.monotonic() + timeout
        while True:
            left = deadline - time.monotonic()
            if left <= 0:
                raise GatedSendError(f"no PHASE1 line after {timeout:.0f} s:\n"
                                     + "\n".join(self.lines[-15:]))
            try:
                line = self._q.get(timeout=min(left, 1.0))
            except queue.Empty:
                continue
            if line is None:
                raise GatedSendError(f"the simulator ended (exit {self.proc.wait()}) before "
                                     "its PHASE1 line:\n" + "\n".join(self.lines[-15:]))
            info = parse_phase1(line)
            if info is not None:
                self.phase1 = info
                if int(info["unacked"]):
                    self.abort()
                    raise GatedSendError(f"{info['unacked']} first-phase messages not "
                                         "acknowledged; stopped before the second phase")
                return info

    def _say(self, word: str) -> None:
        assert self.proc.stdin is not None
        if self.proc.stdin.closed:
            raise GatedSendError(f"could not write {word!r}: the gate was already answered")
        try:
            self.proc.stdin.write(word + "\n")
            self.proc.stdin.flush()
            self.proc.stdin.close()
        except (BrokenPipeError, OSError, ValueError) as exc:
            raise GatedSendError(f"could not write {word!r} to the simulator: {exc}") from exc

    def release(self) -> None:
        """Send `go`: the simulator sends the rest."""
        self._say(GO)

    def abort(self) -> None:
        """Send `stop` (the run ends as interrupted); never raises."""
        with contextlib.suppress(GatedSendError):
            self._say(STOP)

    def finish(self, timeout: float = 600.0) -> Manifest:
        """Wait for the exit (0 required) and load the one new manifest of this seed."""
        try:
            code = self.proc.wait(timeout=timeout)
        except subprocess.TimeoutExpired as exc:
            self.proc.kill()
            raise GatedSendError(f"the simulator did not end within {timeout:.0f} s") from exc
        self._reader.join(timeout=10)
        if code != 0:
            raise GatedSendError(f"the simulator exited {code}:\n" + "\n".join(self.lines[-15:]))
        found = sorted(set(self.manifest_dir.glob(f"run_*_seed{self.seed}.json")) - self._before)
        if len(found) != 1:
            raise GatedSendError(f"expected one new manifest for seed {self.seed}, found {found}")
        try:
            return load_manifest(found[0])
        except (ManifestError, OSError) as exc:
            raise GatedSendError(f"unusable manifest {found[0]}: {exc}") from exc

    def kill(self) -> None:
        """Last resort (a harness abort): stop the compose client; never raises."""
        if self.proc.poll() is None:
            self.abort()
            try:
                self.proc.wait(timeout=60)
            except subprocess.TimeoutExpired:
                self.proc.kill()
