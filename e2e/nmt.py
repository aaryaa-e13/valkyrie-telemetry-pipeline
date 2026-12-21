"""Where a container's memory goes outside the Java heap (Phase 4 slice 6, D4.6).

Every --interval seconds, for each running container that matches --containers, ONE
`docker exec` reads, in this order:

    1. the cgroup's anonymous memory (memory.stat `anon`) and memory.current;
    2. /proc/<pid>/status of every `java` and `python` process: threads and RssAnon; and for
       a JVM the names of its biggest groups of threads (/proc/<pid>/task/*/comm: the first
       15 characters, trailing numbers cut);
    3. for each JVM started with Native Memory Tracking (NMT, SPARK_NMT=summary, `make ...
       NMT=1`): `jcmd <pid> VM.native_memory summary`.

jcmd is a small JVM of its own (about 20 MB for 0.4 s, probed): it starts after 1 and 2 are
read, so a sample never counts it, but the container's peak can. jcmd attaches with
SIGQUIT, which would end a JVM that has no handler for it yet: such a JVM is skipped
(SigCgt in /proc). A JVM without NMT gets no jcmd: only its threads and RssAnon are read.

NMT counts what the JVM itself allocates (heap, metaspace, thread stacks, code cache, GC,
symbols, arenas, direct buffers). It does not see Python, nor what native libraries or the
C allocator (malloc) hold for themselves. That is `rest`:

    rest = cgroup anon - NMT committed (every JVM) - Python's RssAnon

It can be negative: committed memory that was never touched is not resident.

The output is one `NMT {json}` line: per container the reading at the highest anon, the
last reading, each category's maximum, the most threads, and the series. This module judges
one thing, NMT's own cost (`own_within_limit`: at most 50 MB committed, plan section 11,
fixed before the measurement); everything else is reported only. It writes nothing but
--out and never touches Kafka or the lake.

    python -m e2e.nmt --until-file /tmp/stop [--containers valkyrie-spark] [--interval 30]
"""

from __future__ import annotations

import argparse
import json
import re
import subprocess
import sys
import time
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import asdict, dataclass, field
from fnmatch import fnmatchcase
from pathlib import Path
from typing import Any

JOB = "valkyrie-spark"
EVERY_SPARK = "valkyrie-spark*"      # the job, verify (spark-tools), tests, batch, gold
OWN_CATEGORY = "Native Memory Tracking"
OWN_LIMIT_BYTES = 50_000_000
KIB = 1024
MIB = 1024 ** 2

# The image has the jdk.jcmd module but no `jcmd` launcher (D3.6). Small and quick settings:
# this JVM lives in the container it measures.
JCMD = ("java -Xmx16m -XX:+UseSerialGC -XX:TieredStopAtLevel=1 -XX:-UsePerfData "
        "-m jdk.jcmd/sun.tools.jcmd.JCmd")
READ_CMD = r"""
echo "ANON $(awk '$1=="anon"{print $2}' /sys/fs/cgroup/memory.stat)"
echo "CURRENT $(cat /sys/fs/cgroup/memory.current)"
jvms=""
for d in /proc/[0-9]*; do
  p=${d#/proc/}
  n=$(cat "$d/comm" 2>/dev/null) || continue
  case "$n" in java|python*) ;; *) continue ;; esac
  nmt=0
  tr '\0' '\n' < "$d/cmdline" 2>/dev/null | grep -qx -- '-XX:NativeMemoryTracking=[a-z]*' && nmt=1
  s=$(awk '/^Threads:/{t=$2} /^RssAnon:/{a=$2} /^SigCgt:/{c=substr($2,length($2),1)}
           END{print t+0, a+0, (c ~ /[4-7c-f]/) ? 1 : 0}' "$d/status" 2>/dev/null) || continue
  echo "PROC $p $n $s $nmt"
  [ "$n" = java ] && cat "$d"/task/*/comm 2>/dev/null | sed 's/[-# 0-9]*$//' | sort | uniq -c \
    | sort -rn | head -8 | sed "s/^ */TGROUP $p /"
  [ "$n" = java ] && [ "$nmt" = 1 ] && [ "${s##* }" = 1 ] && jvms="$jvms $p"
done
for p in $jvms; do
  echo "NMT $p"
  timeout 20 @JCMD@ "$p" VM.native_memory summary 2>&1
  echo "ENDNMT $p $?"
done
""".replace("@JCMD@", JCMD)

_TOTAL = re.compile(r"^Total: reserved=(\d+)KB, committed=(\d+)KB", re.MULTILINE)
_CATEGORY = re.compile(r"^-\s+(\S.*?) \(reserved=(\d+)KB, committed=(\d+)KB\)\s*$")
_THREADS = re.compile(r"^\s+\(threads? #(\d+)\)")
_STACKS = re.compile(r"^\s+\(stack: reserved=\d+KB, committed=(\d+)KB\)")
_PEAK = re.compile(r"\((malloc|arena)=(\d+)KB #\d+\) \((?:peak=(\d+)KB #\d+|at peak)\)")


class NmtFormatError(ValueError):
    """jcmd's answer is not a VM.native_memory summary."""


def parse_nmt(text: str) -> dict[str, Any]:
    """jcmd's `VM.native_memory summary` (JDK 17) as numbers, all in KiB.

    Returns {reserved_kb, committed_kb, threads, stacks_kb, categories: {name: {reserved_kb,
    committed_kb[, malloc_kb, malloc_peak_kb, arena_kb, arena_peak_kb]}}}.

    Raises:
        NmtFormatError: no total, no category, or the categories do not add up to it.
    """
    total = _TOTAL.search(text)
    if total is None:
        line = next((x.strip() for x in text.splitlines()
                     if x.strip() and not re.fullmatch(r"\d+:", x.strip())), "empty output")
        raise NmtFormatError(line[:200])
    cats: dict[str, dict[str, int]] = {}
    threads = stacks = None
    current: dict[str, int] | None = None
    for line in text.splitlines():
        if m := _CATEGORY.match(line):
            current = cats[m[1]] = {"reserved_kb": int(m[2]), "committed_kb": int(m[3])}
        elif m := _THREADS.match(line):
            threads = int(m[1])
        elif m := _STACKS.match(line):
            stacks = int(m[1])
        elif current is not None and (m := _PEAK.search(line)):
            current[f"{m[1]}_kb"] = int(m[2])
            current[f"{m[1]}_peak_kb"] = int(m[3] or m[2])
    committed = int(total[2])
    added = sum(c["committed_kb"] for c in cats.values())
    # Each number is rounded to a KB on its own. A bigger gap: a category was not parsed.
    if not cats or abs(added - committed) > 2 * len(cats) + 2:
        raise NmtFormatError(f"{len(cats)} categories add up to {added} KB, total {committed} KB")
    return {"reserved_kb": int(total[1]), "committed_kb": committed, "threads": threads,
            "stacks_kb": stacks, "categories": cats}


@dataclass(frozen=True)
class Proc:
    """One java or python process of a container."""

    pid: int
    comm: str
    threads: int
    anon_kb: int
    ready: bool                      # it handles SIGQUIT, so jcmd may attach
    nmt: bool                        # started with -XX:NativeMemoryTracking
    groups: dict[str, int] = field(default_factory=dict)      # a JVM's biggest thread groups


@dataclass
class Sample:
    """One reading of one container (sizes in KiB)."""

    at: str
    anon_kb: int
    current_kb: int
    procs: list[Proc]
    jvms: dict[int, dict[str, Any]] = field(default_factory=dict)      # pid -> parse_nmt()
    errors: list[str] = field(default_factory=list)

    @property
    def python_kb(self) -> int:
        return sum(p.anon_kb for p in self.procs if p.comm != "java")

    @property
    def nmt_kb(self) -> int | None:
        """NMT committed over every JVM; None unless every JVM was read."""
        java = [p.pid for p in self.procs if p.comm == "java"]
        if not java or any(pid not in self.jvms for pid in java):
            return None
        return sum(self.jvms[pid]["committed_kb"] for pid in java)

    @property
    def rest_kb(self) -> int | None:
        n = self.nmt_kb
        return None if n is None else self.anon_kb - n - self.python_kb

    def to_json(self) -> dict[str, Any]:
        return {"at": self.at, "anon_kb": self.anon_kb, "current_kb": self.current_kb,
                "nmt_kb": self.nmt_kb, "python_kb": self.python_kb, "rest_kb": self.rest_kb,
                "procs": [asdict(p) for p in self.procs],
                "jvms": {str(k): v for k, v in self.jvms.items()}, "errors": self.errors}


def parse_sample(text: str, at: str) -> Sample | None:
    """READ_CMD's output as a Sample; None without the cgroup's numbers."""
    anon = current = None
    procs: list[Proc] = []
    blocks: dict[int, list[str]] = {}
    codes: dict[int, int] = {}
    open_pid: int | None = None
    for line in text.splitlines():
        part = line.split()
        if open_pid is not None:
            if part[:2] == ["ENDNMT", str(open_pid)]:
                codes[open_pid] = int(part[2])
                open_pid = None
            else:
                blocks[open_pid].append(line)
        elif part[:1] == ["ANON"] and len(part) == 2:
            anon = int(part[1])
        elif part[:1] == ["CURRENT"] and len(part) == 2:
            current = int(part[1])
        elif part[:1] == ["PROC"] and len(part) == 7:
            procs.append(Proc(int(part[1]), part[2], int(part[3]), int(part[4]),
                              part[5] == "1", part[6] == "1"))
        elif part[:1] == ["TGROUP"] and len(part) >= 3 and procs and procs[-1].pid == int(part[1]):
            procs[-1].groups[" ".join(part[3:]) or "(no name)"] = int(part[2])
        elif part[:1] == ["NMT"] and len(part) == 2:
            open_pid = int(part[1])
            blocks[open_pid] = []
    if anon is None or current is None:
        return None
    s = Sample(at, anon // KIB, current // KIB, procs)
    for pid, lines in blocks.items():
        try:
            s.jvms[pid] = parse_nmt("\n".join(lines))
        except NmtFormatError as exc:
            s.errors.append(f"pid {pid} (jcmd exit {codes.get(pid)}): {exc}")
    return s


@dataclass
class ContainerNmt:
    """Every reading of one container."""

    name: str
    samples: list[Sample] = field(default_factory=list)
    failed: int = 0                  # docker exec failed (a container that just stopped)

    def _max_categories(self) -> dict[str, int]:
        out: dict[str, int] = {}
        for s in self.samples:
            for jvm in s.jvms.values():
                for name, c in jvm["categories"].items():
                    out[name] = max(out.get(name, 0), c["committed_kb"])
        return dict(sorted(out.items(), key=lambda kv: -kv[1]))

    def _groups_at_max(self) -> dict[str, int]:
        """The thread groups of the JVM reading with the most threads."""
        jvms = [p for s in self.samples for p in s.procs if p.comm == "java"]
        return max(jvms, key=lambda p: p.threads).groups if jvms else {}

    def to_json(self, series: bool = True) -> dict[str, Any]:
        read = [s for s in self.samples if s.nmt_kb is not None]
        cats = self._max_categories()
        own = cats.get(OWN_CATEGORY)
        out: dict[str, Any] = {
            "samples": len(self.samples), "samples_with_nmt": len(read), "failed": self.failed,
            "errors": [e for s in self.samples for e in s.errors][:20],
            "threads_max": {k: max((p.threads for s in self.samples for p in s.procs
                                    if (p.comm == "java") == (k == "java")), default=None)
                            for k in ("java", "python")},
            "thread_groups_at_max": self._groups_at_max(),
            "max_committed_kb": cats, "own_kb_max": own,
            "own_within_limit": None if own is None else own * KIB <= OWN_LIMIT_BYTES,
            "rest_kb_max": max((s.rest_kb for s in read if s.rest_kb is not None), default=None),
            "at_max_anon": max(read, key=lambda s: s.anon_kb).to_json() if read else None,
            "last": read[-1].to_json() if read else None}
        if series:
            out["series"] = [s.to_json() for s in self.samples]
        return out


def matching(names: Iterable[str], patterns: Sequence[str]) -> list[str]:
    """The names that match any pattern (exact, or with * as in the shell)."""
    return sorted(n for n in names if any(fnmatchcase(n, p) for p in patterns))


def running() -> list[str]:
    r = subprocess.run(["docker", "ps", "--format", "{{.Names}}"], capture_output=True,
                       text=True, check=False, timeout=30)
    return r.stdout.split()


def read(name: str) -> str | None:
    try:
        r = subprocess.run(["docker", "exec", name, "sh", "-c", READ_CMD],
                           capture_output=True, text=True, check=False, timeout=60)
    except subprocess.TimeoutExpired:
        return None
    return r.stdout if r.returncode == 0 or "ANON " in r.stdout else None


def sample_until(stop: Callable[[], bool], patterns: Sequence[str], interval: float = 30.0,
                 names: Callable[[], Iterable[str]] = running,
                 reader: Callable[[str], str | None] = read,
                 sleep: Callable[[float], None] = time.sleep,
                 clock: Callable[[], float] = time.monotonic,
                 now: Callable[[], str] = lambda: time.strftime("%H:%M:%S", time.gmtime())
                 ) -> dict[str, ContainerNmt]:
    """Read at once, then every `interval` s, and once more when `stop` says so."""
    out: dict[str, ContainerNmt] = {}
    while True:
        last = stop()
        t0 = clock()
        for n in matching(names(), patterns):
            c = out.setdefault(n, ContainerNmt(n))
            text = reader(n)
            s = None if text is None else parse_sample(text, now())
            if s is None:
                c.failed += 1
            else:
                c.samples.append(s)
        if last:
            return out
        while not stop() and clock() - t0 < interval:
            sleep(min(1.0, interval))


def report(found: Mapping[str, ContainerNmt], interval: float, series: bool = True
           ) -> dict[str, Any]:
    return {"interval_s": interval,
            "containers": {n: c.to_json(series) for n, c in sorted(found.items())}}


def without_series(doc: Mapping[str, Any]) -> dict[str, Any]:
    """The report without its series, for a SUMMARY line."""
    return {**doc, "containers": {n: {k: v for k, v in c.items() if k != "series"}
                                  for n, c in (doc.get("containers") or {}).items()}}


class Child:
    """This module in a child process, beside another sampler; stopped by its file."""

    def __init__(self, stop_file: Path, containers: Sequence[str], interval: float = 30.0,
                 max_seconds: float = 7200.0) -> None:
        self._proc = subprocess.Popen(
            [sys.executable, "-m", "e2e.nmt", "--until-file", str(stop_file),
             "--interval", str(interval), "--max-seconds", str(max_seconds),
             "--containers", *containers],
            stdout=subprocess.PIPE, stderr=subprocess.STDOUT, text=True)

    def result(self) -> dict[str, Any]:
        """The report, once the stop file exists."""
        try:
            out, _ = self._proc.communicate(timeout=180)
        except subprocess.TimeoutExpired:
            self._proc.kill()
            return {"measured": False, "reason": "the NMT sampler did not stop"}
        for line in out.splitlines():
            if line.startswith("NMT "):
                return {"measured": True, **json.loads(line[len("NMT "):])}
        return {"measured": False, "reason": out[-500:]}


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Sample Spark containers' native memory (NMT)")
    p.add_argument("--until-file", type=Path, required=True)
    p.add_argument("--containers", nargs="+", default=[JOB],
                   help="container names; * as in the shell")
    p.add_argument("--interval", type=float, default=30.0)
    p.add_argument("--max-seconds", type=float, default=7200.0)
    p.add_argument("--out", type=Path, help="also write the report to this file")
    a = p.parse_args(argv)
    t0 = time.monotonic()
    found = sample_until(lambda: a.until_file.exists() or time.monotonic() - t0 > a.max_seconds,
                         a.containers, a.interval)
    doc = report(found, a.interval)
    if a.out is not None:
        a.out.parent.mkdir(parents=True, exist_ok=True)
        a.out.write_text(json.dumps(doc, indent=1) + "\n", encoding="utf-8")
    print("NMT " + json.dumps(doc, sort_keys=True), flush=True)
    return 0


if __name__ == "__main__":
    sys.exit(main())
