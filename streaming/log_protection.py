"""Delta log protection: `delta.enableExpiredLogCleanup = false` on every table (D4.0, D1).

Phase 4 slice 1 (plan `docs/plans/phase4-plan.md` 5.2-5.8). Standard library only, like
`streaming.lease`, so the laptop wrapper (`e2e/maintenance_run.py`, `make log-protect`,
`make log-check`) and the maintenance job (`streaming/maintenance.py`) share it. It reads
the JSON commit files only, never Spark, so what it says is what is on disk.

Delta 4.4.1 deletes JSON commits and checkpoints older than 30 days (by file time) right
after it writes a checkpoint, unless the table property `delta.enableExpiredLogCleanup` is
"false". Our readers need every commit from version 0 (plan 5.4), so each table gets the
property through one `ALTER TABLE ... SET TBLPROPERTIES` (a metadata-only commit). A table
counts as protected only when the newest metaData action in its JSON log has the value
"false"; a log without any metaData action left (version 0 already cleaned up) is not.

New tables get the property from the session default in `streaming/spark_session.py`
(pin L4). The streaming job, gold and replay refuse to start while a table they write
exists without it (`unprotected`, `refusal`; D4.1): a checkpoint they write could
otherwise delete old commit files.

Kept apart from `common.delta_log` on purpose (plan M5): 14 Spark test files import that
module, and D3.5's gate runs every Spark file that imports a changed module.
"""

from __future__ import annotations

import json
import re
from collections.abc import Mapping
from pathlib import Path
from typing import Any

PROPERTY = "delta.enableExpiredLogCleanup"
PROTECTED = "false"
OPERATION = "SET TBLPROPERTIES"
COMMIT_RE = re.compile(r"^(\d{20})\.json$")
VERSIONED_RE = re.compile(r"^\d{20}\.")       # a commit, checkpoint or checksum file
# A write's temp file and its Hadoop checksum, left when the write was interrupted before
# its rename, e.g. `.00000000000000000016.crc.<uuid>.tmp` and `..00000000000000000016.crc.
# <uuid>.tmp.crc` (the rehearsal's kill, slice 1 report 4.3). Delta reads neither.
TEMP_RE = re.compile(r"^\..*\.tmp(\.crc)?$")


class LogProtectionError(ValueError):
    """A table's JSON log cannot answer (no `_delta_log`, no metaData, a commit missing)."""


def _log(table: Path | str) -> Path:
    return Path(table) / "_delta_log"


def log_versions(table: Path | str) -> list[int]:
    """Versions of the JSON commit files, oldest first ([] when there is no `_delta_log`)."""
    log = _log(table)
    if not log.is_dir():
        return []
    return sorted(int(m.group(1)) for f in log.iterdir() if (m := COMMIT_RE.match(f.name)))


def completeness_problem(versions: list[int]) -> str | None:
    """Why these JSON commit versions are not 0..newest without a gap; None when they are."""
    if not versions:
        return "no JSON commit"
    if versions[0] != 0:
        return f"JSON commit 0 is missing (the oldest left is version {versions[0]})"
    if len(versions) != versions[-1] + 1:
        gaps = sorted(set(range(versions[-1] + 1)) - set(versions))
        return f"{len(gaps)} version(s) missing between 0 and {versions[-1]}: {gaps[:10]}"
    return None


def read_actions(table: Path | str, version: int) -> list[dict[str, Any]]:
    """The actions of one JSON commit. LogProtectionError when the file is missing."""
    f = _log(table) / f"{version:020d}.json"
    try:
        text = f.read_text(encoding="utf-8")
    except FileNotFoundError as exc:
        raise LogProtectionError(f"commit file missing: {f}") from exc
    # Not splitlines(): it also cuts at U+0085, U+2028 and U+2029, and Delta writes the smallest
    # and largest text of each file into its log as it is (WHAT_BROKE, Phase 5).
    return [json.loads(line) for line in text.split("\n") if line.strip()]


def metadata_at(table: Path | str, version: int) -> tuple[int, dict[str, Any]]:
    """(v, metaData) of the newest JSON commit v <= `version` that has a metaData action:
    the table's metadata as of `version`. LogProtectionError if no remaining commit has one."""
    for v in range(version, -1, -1):
        f = _log(table) / f"{v:020d}.json"
        if not f.exists():
            break
        for action in read_actions(table, v):
            if "metaData" in action:
                return v, action["metaData"]
    raise LogProtectionError(f"{_log(table)}: no metaData action in the JSON commits up to "
                             f"version {version}; the table's properties cannot be read")


def table_properties(table: Path | str) -> dict[str, str]:
    """The newest metaData's `configuration`, from the JSON log."""
    versions = log_versions(table)
    if not versions:
        raise LogProtectionError(f"{_log(table)}: no JSON commit (not a Delta table?)")
    return dict(metadata_at(table, versions[-1])[1].get("configuration") or {})


def is_protected(table: Path | str) -> bool:
    return table_properties(table).get(PROPERTY) == PROTECTED


def alter_statement(table: str) -> str:
    """The one statement `make log-protect` runs per table (no other property, D2)."""
    return f"ALTER TABLE delta.`{table}` SET TBLPROPERTIES ('{PROPERTY}' = '{PROTECTED}')"


def protect_commit_problems(before: Mapping[str, Any],
                            actions: list[dict[str, Any]]) -> list[str]:
    """Why `actions` is not exactly one log-protect ALTER on top of metaData `before`: only
    a commitInfo with operation SET TBLPROPERTIES and one metaData, equal to `before` except
    that the property is now "false" (and was not before). [] when it is one."""
    problems: list[str] = []
    kinds = sorted(k for a in actions for k in a)
    if kinds != ["commitInfo", "metaData"]:
        problems.append(f"actions are {kinds}, not only commitInfo and metaData")
    ops = [a["commitInfo"].get("operation") for a in actions if "commitInfo" in a]
    if ops != [OPERATION]:
        problems.append(f"operation {ops}, not {OPERATION}")
    metas = [a["metaData"] for a in actions if "metaData" in a]
    if len(metas) != 1:
        return problems
    after = metas[0]
    conf_before = dict(before.get("configuration") or {})
    conf_after = dict(after.get("configuration") or {})
    if conf_before.get(PROPERTY) == PROTECTED:
        problems.append(f"{PROPERTY} was already {PROTECTED!r} before this commit")
    if conf_after.get(PROPERTY) != PROTECTED:
        problems.append(f"{PROPERTY} is {conf_after.get(PROPERTY)!r} after it, not "
                        f"{PROTECTED!r}")
    conf_before.pop(PROPERTY, None)
    conf_after.pop(PROPERTY, None)
    if conf_after != conf_before:
        problems.append(f"other properties changed: {conf_before} -> {conf_after}")
    for key in sorted((set(before) | set(after)) - {"configuration"}):
        if before.get(key) != after.get(key):
            problems.append(f"metaData {key} changed")
    return problems


def protect_commits(table: Path | str) -> list[int]:
    """Versions whose metaData turned the property to "false" (from any other value or from
    absent), scanning the JSON log from version 0. Needs a complete log."""
    out: list[int] = []
    previous: str | None = None
    for v in log_versions(table):
        for action in read_actions(table, v):
            if "metaData" in action:
                now = (action["metaData"].get("configuration") or {}).get(PROPERTY)
                if now == PROTECTED and previous != PROTECTED:
                    out.append(v)
                previous = now
    return out


def problems_after(table: Path | str, version: int) -> list[str]:
    """Each commit after `version` must be a log-protect ALTER (plan M3: the bronze commits
    after the version silver consumed). One line per commit that is not."""
    out: list[str] = []
    for v in (x for x in log_versions(table) if x > version):
        before = metadata_at(table, v - 1)[1]
        out += [f"version {v}: {p}" for p in protect_commit_problems(before,
                                                                     read_actions(table, v))]
    return out


def temp_files(table: Path | str) -> list[str]:
    """Temp files in the table's `_delta_log` (TEMP_RE): left by an interrupted write, or
    a write in progress. `make log-check` reports them and never fails on them (owner,
    2026-12-18)."""
    log = _log(table)
    if not log.is_dir():
        return []
    return sorted(f.name for f in log.iterdir() if TEMP_RE.match(f.name))


def table_report(table: Path | str) -> dict[str, Any]:
    """`make log-check` for one table: newest version, completeness, the property, and the
    temp files in its log (reported only)."""
    versions = log_versions(table)
    rep: dict[str, Any] = {"newest": versions[-1] if versions else None,
                           "json_commits": len(versions),
                           "complete": completeness_problem(versions) is None,
                           "problem": completeness_problem(versions)}
    try:
        rep["property"] = table_properties(table).get(PROPERTY)
    except LogProtectionError as exc:
        rep["property"], rep["problem"] = None, rep["problem"] or str(exc)
    rep["protected"] = rep["property"] == PROTECTED
    rep["protect_commits"] = protect_commits(table) if rep["complete"] else None
    rep["temp_files"] = temp_files(table)
    return rep


# --- the start-up check of the job, gold and replay (D4.1) --------------------------------------

def has_log(table: Path | str) -> bool:
    """True when the table's `_delta_log` holds a commit, checkpoint or checksum file."""
    log = _log(table)
    return log.is_dir() and any(VERSIONED_RE.match(f.name) for f in log.iterdir())


def unprotected(tables: Mapping[str, Path | str]) -> dict[str, str]:
    """{name: why} for each table that exists (`has_log`) but whose JSON log does not say
    the property is "false": its newest metaData sets another value or none, or cannot be
    read (no JSON commit left, or no metaData action in the JSON commits). A table that does
    not exist yet is not listed: the process's own session creates it with the property
    (the session default, pin L4). Reads JSON files only."""
    out: dict[str, str] = {}
    for name, table in tables.items():
        if not has_log(table):
            continue
        try:
            value = table_properties(table).get(PROPERTY)
        except LogProtectionError as exc:
            out[name] = str(exc)
            continue
        if value != PROTECTED:
            out[name] = (f"{PROPERTY} is not set" if value is None
                         else f"{PROPERTY} is {value!r}")
    return out


def refusal(who: str, problems: Mapping[str, str]) -> str:
    """The start-up refusal of the job, gold and replay when `unprotected` found tables."""
    listed = "; ".join(f"{name}: {why}" for name, why in sorted(problems.items()))
    return (f"{who} refuses to start: Delta's log cleanup is not turned off on "
            f"{len(problems)} table(s) it writes ({listed}). A checkpoint it writes could "
            f"delete old commit files that verify, gold and maintenance read (D4.1). With "
            f"the job stopped, run `make log-protect CONFIRM=1`, then `make log-check`")
