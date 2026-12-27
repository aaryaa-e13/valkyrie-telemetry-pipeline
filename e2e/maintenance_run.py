"""`make optimize`, `make vacuum-dry`, `make vacuum`: the laptop wrapper around
streaming.maintenance (Phase 3 slice 6a, plan sections 4.2, 5 and 7; D3.11).

Live lake (data/lake). Order; each refusal is exit 2 and writes nothing:
    1. refuse if the streaming job (container valkyrie-spark) is running;
    2. take BOTH leases, writer.lease and gold.lease, with one token (O_EXCL): the job, a
       replay and gold all refuse while they exist. A lease left by a crashed maintenance
       run (holder `mt-...`) is taken over by D3.10's rule: written on this host, pid
       dead, no spark-batch container running (kept aside as `*.stale-*`). Any other
       holder: refuse;
    3. preconditions (any failure: both leases released, exit 2):
       a. P == C == T in the silver checkpoint (no batch in flight);
       b. caught up: bronze's newest version is the one silver's batch C consumed, and
          silver, late, DLQ and resolutions have no data-changing commit after the newest
          recorded cut (control row or completed replay);
       c. no replay and no gold run is incomplete (`started` without `completed`);
       d. VACUUM (dry or real) only: the newest completed gold run is at the newest cut;
       e. the real VACUUM only, rule #6 (D3.11): no file it may delete (the approved list,
          plus the independent list recomputed now: files that aged since the dry run) is
          listed by a version a pinned cut reads (the newest control cut, the newest
          completed replay, the newest gold run; per cut table: silver, late, DLQ,
          resolutions). A cut table whose log cannot be read from commit 0 counts as a
          conflict. A real VACUUM on a copy is refused (the rule reads the live cuts);
       f. the real VACUUM only, the checked list (owner, 2026-12-16): every file VACUUM
          may delete within the next hour (the independent list at now + 1 h) is in the
          approved list or is an orphan with 0 rows (one that aged since the dry run:
          named); a removed file is never allowed (Q3 A), nor an orphan with rows. Written
          to data/status/vacuum-allowed-<token>.json with `valid_until` (now + 1 h) for
          the job, which runs Delta's DRY RUN of every table right before its VACUUMs and
          refuses (nothing deleted) on any file not in it;
    4. `--backup LABEL`: copy data/lake, data/checkpoints and data/status to
       data/backup/<UTC>-<LABEL>/ (file times kept; lease files left out), with a sha256
       list checked on the copy;
    5. run streaming.maintenance in spark-batch;
    6. checks after the job (each failure: exit 1, leases KEPT for the next run):
       optimize  each table's new commits change no data (dataChange false, 0 rows
                 appended); every file any version lists is on disk; then a second job
                 run, check-versions: every version's count == the log's;
       vacuum-dry  per table, Delta's list == the independent list
                 (e2e.faults_check.vacuum_candidates); no orphan with rows; no listed file
                 in the newest version; rule #6 (3e) on Delta's list, REPORTED (`rule6`)
                 and never a failure. Saved to data/status/vacuum-dry-<UTC>.json;
       vacuum    needs `--approved <dry-run file>`, saved at most 24 hours ago (owner,
                 2026-12-16); every table must be "eligible" in it (only orphans); the
                 files deleted == the approved list (a file that aged past the retention
                 since the dry run only if the checked list of 3f has it: reported by
                 name); only VACUUM START / END commits were added; every file any version
                 lists is on disk; then check-versions;
    7. both leases released.

The job gets one hour per run. If a run that only reads (vacuum-dry, check-versions) is not done by
then, its container is stopped and both leases are given back: exit 1, and nothing is left behind.
After a run that writes, the leases stay, because nobody knows how far it came (D10.5).

optimize and vacuum first refuse (exit 2, no lease taken, nothing written) while a named
table of the lake they work on exists without delta.enableExpiredLogCleanup = false in its
JSON log, as the streaming job, gold and replay do (D4.1); the job checks it again.
vacuum-dry writes no commit and is not checked; log-protect sets the property.

A copy of the lake (`--lake data/backup/.../lake`): steps 1-4 and 7 are skipped (nothing
live is touched); the job and the checks run against the copy.

`--op backup --backup LABEL` (`make lake-backup`): steps 1-4 and 7 only, no Spark job: the
dated copy taken under both leases with the same preconditions (copy #1 before the OPTIMIZE
trial on a copy, plan 4.4).

Prints one `MAINTENANCE {json}` line. Exit code: 0, 1 (a check or the job failed) or 2.

`--op log-protect --confirm` (`make log-protect`, Phase 4 slice 1, plan 5.8; D4.0 D1): one
`ALTER TABLE ... SET TBLPROPERTIES ('delta.enableExpiredLogCleanup' = 'false')` per table
that lacks it, so Delta never deletes a commit file of ours. Steps 1-4, then the job, then:
    - preconditions as 3a-3c, plus every table's JSON log complete 0..N. "Caught up" (3b)
      also accepts bronze commits after the version silver consumed when each is a
      log-protect ALTER (plan M3: the re-run after a kill finds bronze's ALTER there);
    - leases (step 2): only a stale lease of an earlier log-protect run (holder
      `mt-log-protect-...`) is taken over, by D3.10's rule (plan C3, M4). The other ops do
      not take over a log-protect lease: `make log-protect` finishes its own run;
    - the job ALTERs only the tables whose JSON log is not yet protected; none: no job;
    - checks (each failure: exit 1, leases KEPT; re-run the same command): per table, a
      table ALTERed now has exactly one new commit, only commitInfo (SET TBLPROPERTIES)
      and metaData, equal to the metaData before except the property; a table already
      protected has no new commit; every JSON commit 0..N is on disk; the property reads
      "false" in the JSON log; over the whole log exactly one commit set it.
On a copy (`--lake <folder>/lake` under data/, with the copy's `checkpoints/` beside it,
plan M1) every step runs against the copy, its own leases included (M2), except the
backup. `--op log-check` (`make log-check`): read-only, no lease, no Spark; per table the
newest version, completeness and the property, and the temp files an interrupted write
left in the log (reported, never a failure). Exit 0 only when every table is complete and
protected.

    .venv/bin/python -m e2e.maintenance_run --op vacuum-dry --backup pre-vacuum
    .venv/bin/python -m e2e.maintenance_run --op log-protect --confirm --backup pre-log-protect
"""

from __future__ import annotations

import argparse
import hashlib
import json
import os
import shutil
import sys
import time
from collections.abc import Callable, Iterable, Mapping, Sequence
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from pathlib import Path
from typing import Any
from urllib.parse import unquote

from common import delta_log
from e2e import faults_check as fc
from e2e.replay_run import Paths as ReplayPaths
from e2e.replay_run import State, read_state
from streaming import lease
from streaming import log_protection as lp
from streaming.start_guard import committed_source_offset

EXIT_OK, EXIT_FAILED, EXIT_REFUSED = 0, 1, 2
JOB = "valkyrie-spark"
OPS = ("optimize", "vacuum-dry", "vacuum", "backup", "log-protect", "log-check")
LOG_PROTECT_HOLDER = "mt-log-protect-"     # new_token("log-protect")'s prefix (plan M4)
RETAIN_HOURS = 168
READ_ONLY_OPS = ("vacuum-dry", "check-versions")            # what the job does without writing
TIMED_OUT = 124                   # such a run was ended after its time, container included
APPROVED_MAX_AGE_S = 24 * 3600    # owner, 2026-12-16: an older approved dry run is refused
LOOKAHEAD_S = 3600                # step 3f checks the files that age within this time
TABLES: dict[str, str] = {               # the same names as streaming.maintenance.TABLES
    "bronze": "bronze/game_events",
    "silver": "silver/game_events",
    "late": "silver/late_events",
    "dlq": "silver/dead_letter",
    "control": "_control/silver_batches",
    "resolutions": "_control/dlq_resolutions",
    "replays": "_control/replays",
    "gold_runs": "gold/_runs",
    "match_results": "gold/match_results",
    "champion_patch_stats": "gold/champion_patch_stats",
}
CUT_TABLES = ("silver", "late", "dlq", "resolutions")     # the order of a cut tuple
PROTECTION_CHECKED_OPS = ("optimize", "vacuum")             # the ops that commit (D4.1)
DEFAULT_TABLES = {"optimize": ("silver", "control"), "vacuum-dry": tuple(TABLES),
                  "vacuum": (), "backup": (), "log-protect": tuple(TABLES),
                  "log-check": tuple(TABLES)}


@dataclass(frozen=True)
class Paths:
    data: Path = Path("data")

    @property
    def lake(self) -> Path:
        return self.data / "lake"

    @property
    def writer_lease(self) -> Path:
        return self.lake / "_control" / "writer.lease"

    @property
    def gold_lease(self) -> Path:
        return self.lake / "_control" / "gold.lease"

    @property
    def checkpoint(self) -> Path:
        return self.data / "checkpoints" / "silver"

    def table(self, name: str, lake: Path | None = None) -> Path:
        return (lake or self.lake) / TABLES[name]


@dataclass
class Ops:
    """Everything the wrapper does outside its own files (faked in unit tests)."""

    job_running: Callable[[], bool]
    batch_running: Callable[[], bool]
    run_job: Callable[..., tuple[int, str]]  # (op, tables, lake, token[, allowed=path])
    read_state: Callable[[], State]
    now: Callable[[], float] = time.time


@dataclass
class Report:
    op: str
    token: str
    tables: list[str]
    lake: str
    leases: str = "not taken"
    takeovers: list[dict[str, Any]] = field(default_factory=list)
    preconditions: dict[str, Any] = field(default_factory=dict)
    backup: dict[str, Any] | None = None
    job_exit: int | None = None
    job: list[dict[str, Any]] = field(default_factory=list)
    checks: dict[str, Any] = field(default_factory=dict)
    problems: list[str] = field(default_factory=list)
    saved: str | None = None
    refused: str | None = None
    exit_code: int = EXIT_OK


class Refused(Exception):
    pass


def new_token(op: str, now: datetime | None = None) -> str:
    return f"mt-{op}-{(now or datetime.now(UTC)).strftime('%Y%m%dT%H%M%SZ')}-{os.getpid()}"


def job_lines(output: str) -> list[dict[str, Any]]:
    """The job's `maintenance ...` log records, in order."""
    out = []
    for line in output.splitlines():
        try:
            rec = json.loads(line)
        except ValueError:
            continue
        if isinstance(rec, dict) and str(rec.get("msg", "")).startswith("maintenance "):
            out.append(rec)
    return out


# --- leases ----------------------------------------------------------------------------------

def may_take_over(op: str, holder: str) -> bool:
    """Whose stale lease an op may take over (plan M4). log-protect: only a log-protect
    run's (replay's same-id rule; C3: the same command finishes its own run). Any other op:
    a maintenance run's, never a log-protect run's."""
    if op == "log-protect":
        return holder.startswith(LOG_PROTECT_HOLDER)
    return holder.startswith("mt-") and not holder.startswith(LOG_PROTECT_HOLDER)


def take_leases(paths: Paths, token: str, ops: Ops, rep: Report, op: str = "") -> None:
    taken: list[Path] = []
    try:
        for p in (paths.writer_lease, paths.gold_lease):
            try:
                lease.acquire(p, token)
            except lease.LeaseHeldError as exc:
                held = lease.read(p)
                if held is None or not may_take_over(op, held.holder):
                    if held is not None and held.holder.startswith(LOG_PROTECT_HOLDER):
                        raise Refused(f"{exc}: a log-protect run holds it; run make "
                                      "log-protect again to finish it") from None
                    if held is not None and held.holder.startswith("mt-"):
                        raise Refused(f"{exc}: another maintenance run holds it; finish it "
                                      "with its own command first") from None
                    raise Refused(f"{exc}: a replay, gold or another writer holds it") from None
                try:
                    t = lease.take_over_stale(p, token, service_running=ops.batch_running)
                except lease.LeaseError as exc2:
                    raise Refused(f"{exc}; not taken over: {exc2}") from None
                rep.takeovers.append({"lease": str(p), "stale": asdict(t.stale),
                                      "kept_as": t.kept_as})
            taken.append(p)
    except Refused:
        for p in taken:
            lease.release(p, token)
        raise
    rep.leases = "held"


def release_leases(paths: Paths, token: str, rep: Report) -> None:
    for p in (paths.writer_lease, paths.gold_lease):
        if (h := lease.read(p)) is not None and h.holder == token:
            lease.release(p, token)
    rep.leases = "released"


# --- preconditions ---------------------------------------------------------------------------

def consumed_bronze_version(checkpoint: Path) -> tuple[int | None, str | None]:
    """The newest bronze version silver's batch C consumed, or (None, why). Written again
    from streaming/verify_manifest.consumed_bronze_version (a Spark module)."""
    committed = committed_source_offset(checkpoint)
    if committed is None or committed[1] is None:
        return None, "no committed silver batch with readable offsets"
    c, offset = committed
    if offset.get("isStartingVersion") or "reservoirVersion" not in offset:
        return None, f"batch {c} ended inside the initial snapshot"
    if int(offset.get("index", -1)) != -1:
        return None, f"batch {c} ended in the middle of a bronze version"
    return int(offset["reservoirVersion"]) - 1, None


def preconditions(op: str, paths: Paths, state: State) -> dict[str, Any]:
    """Steps 3a-3d. Returns what was read; raises Refused on the first failure."""
    out: dict[str, Any] = {"state": asdict(state)}
    if not state.quiescent:
        raise Refused(f"silver checkpoint not quiescent: P {state.planned}, C "
                      f"{state.committed}, T {state.txn}; needs P == C == T (start the job "
                      "once to finish the batch, then stop it)")
    bronze_v = delta_log.current_version(paths.table("bronze"))
    consumed, why = consumed_bronze_version(paths.checkpoint)
    out["bronze"] = {"newest": bronze_v, "consumed": consumed}
    if consumed is None or consumed != bronze_v:
        after = protect_commits_after(op, paths, consumed, bronze_v)
        if after is None or after[1]:
            raise Refused(f"not caught up: bronze is at v{bronze_v}, silver consumed up to "
                          f"{consumed if consumed is not None else why}; start the job until "
                          "it is idle, then stop it"
                          + (f" (not only log-protect ALTERs after it: {after[1][:3]})"
                             if after else ""))
        out["bronze"]["log_protect_commits_after_consumed"] = after[0]
    ctl = [r for r in fc.cut_rows(paths.table("control"), ("silver_query_id", "batch_id"))
           if r["silver_query_id"] == state.query_id and fc.cut_tuple(r) is not None]
    rp = fc.cut_rows(paths.table("replays"), ("replay_id", "phase"))
    gr = fc.cut_rows(paths.table("gold_runs"), ("run_id", "phase"))
    control_cut = max((fc.cut_tuple(r) for r in ctl), default=None)
    replay = fc.newest_completed_cut(rp, "replay_id")
    gold = fc.newest_completed_cut(gr, "run_id")
    cuts = [c for c in (control_cut, replay[1] if replay else None) if c is not None]
    if not cuts:
        raise Refused("no recorded cut (no Phase 3 control row)")
    newest = max(cuts)
    out["cuts"] = {"control": control_cut, "replay": replay, "gold": gold, "newest": newest}
    late = {t: fc.data_change_commits(paths.table(t), v)
            for t, v in zip(CUT_TABLES, newest, strict=True)}
    out["data_commits_after_cut"] = late
    if any(late.values()):
        raise Refused(f"not caught up: data written after the newest cut {newest}: {late}")
    inc = {"replays": fc.incomplete(rp, "replay_id"), "gold_runs": fc.incomplete(gr, "run_id")}
    out["incomplete"] = inc
    if any(inc.values()):
        raise Refused(f"incomplete runs {inc}: finish them first (make replay with the same "
                      "id; make gold)")
    if op.startswith("vacuum"):
        if gold is None or gold[1] != newest:
            raise Refused(f"the newest gold run {gold} is not at the newest cut {newest}: "
                          "run make gold first")
        out["pinned"] = pinned_versions({"control": control_cut,
                                         "replay": replay[1] if replay else None,
                                         "gold": gold[1]})
    return out


def protect_commits_after(op: str, paths: Paths, consumed: int | None, newest: int | None
                          ) -> tuple[list[int], list[str]] | None:
    """Plan M3, log-protect only: bronze's commits after the version silver consumed, and
    why any of them is not a log-protect ALTER (no data, only the property). None when the
    rule does not apply (another op, nothing consumed, bronze not ahead)."""
    if op != "log-protect" or consumed is None or newest is None or newest <= consumed:
        return None
    try:
        problems = lp.problems_after(paths.table("bronze"), consumed)
    except lp.LogProtectionError as exc:
        problems = [str(exc)]
    return list(range(consumed + 1, newest + 1)), problems


# --- rule #6: no file a pinned cut reads is vacuumed (D3.11, owner decision 1) ---------------

def pinned_versions(cuts: Mapping[str, tuple[int, ...] | None]) -> dict[str, dict[str, int]]:
    """Per cut table, the version each pinned cut reads: {"silver": {"control": 274, ...}}."""
    return {t: {who: int(cut[i]) for who, cut in cuts.items() if cut is not None}
            for i, t in enumerate(CUT_TABLES)}


def pinned_conflicts(table: Path, versions: Mapping[str, int], files: Iterable[str]
                     ) -> dict[str, list[str]]:
    """The files (paths relative to the table) that a pinned version of this table lists,
    as {"<who> v<version>": [files]}; {} when none. Reads the JSON commits from 0, so it
    raises ValueError once commit 0 is gone (Delta's log cleanup) or for a version the
    table does not have."""
    commits = delta_log.read_commits(table)
    if not commits or commits[0][0] != 0:
        raise ValueError(f"{table}: JSON commit 0 is missing; cannot read a pinned version")
    listed = set(files)
    out: dict[str, list[str]] = {}
    for who, v in sorted(versions.items()):
        if v > commits[-1][0]:
            raise ValueError(f"{table}: {who} pins v{v}, newer than the table's newest "
                             f"v{commits[-1][0]}")
        at_v = {unquote(a["path"]) for a in delta_log.live_adds([c for c in commits
                                                                  if c[0] <= v])}
        hit = sorted(listed & at_v)
        if hit:
            out[f"{who} v{v}"] = hit
    return out


def check_pinned(paths: Paths, lake: Path, pinned: Mapping[str, Mapping[str, int]],
                 lists: Mapping[str, Iterable[str]]) -> tuple[dict[str, Any], list[str]]:
    """Rule #6 on each table's VACUUM list: (per-table report, conflicts as text). Only the
    cut tables are pinned; a cut table whose pinned versions cannot be read is a conflict."""
    report: dict[str, Any] = {}
    conflicts: list[str] = []
    for t, files in lists.items():
        listed = sorted(set(files))
        versions = dict(pinned.get(t, {})) if t in CUT_TABLES else {}
        try:
            hit = pinned_conflicts(paths.table(t, lake), versions, listed) if versions else {}
        except ValueError as exc:
            hit = {"not checkable": [str(exc)]}
        report[t] = {"listed": len(listed), "cut_table": t in CUT_TABLES,
                     "pinned_versions": versions, "conflicts": hit}
        conflicts += [f"{t}: {who}: {fs[:5]}" for who, fs in hit.items()]
    return report, conflicts


def vacuum_rule6(paths: Paths, tables: Sequence[str], approved: Mapping[str, Any],
                 pinned: Mapping[str, Mapping[str, int]], now: float) -> dict[str, Any]:
    """Rule #6 before a real VACUUM (step 3e): every file it may delete (the approved list,
    plus, for a cut table, the independent list now: files that aged since the dry run)
    against every pinned version. Raises Refused on any conflict; returns the report."""
    lists: dict[str, set[str]] = {}
    for t in tables:
        lists[t] = set(approved["tables"][t]["paths"])
        if t in CUT_TABLES:
            try:
                now_list = fc.vacuum_candidates(paths.table(t), now, RETAIN_HOURS)["files"]
            except ValueError as exc:
                raise Refused(f"rule #6: {t}: {exc}") from None
            lists[t] |= {e["path"] for e in now_list}
    report, conflicts = check_pinned(paths, paths.lake, pinned, lists)
    if conflicts:
        raise Refused(f"rule #6: the VACUUM list has files a pinned cut reads: {conflicts}")
    return report


def approved_age(approved: Mapping[str, Any], now: float) -> float:
    """Seconds since the approved dry run was saved. Refused when the file has no
    `saved_at`, is dated in the future, or is older than 24 hours (owner, 2026-12-16)."""
    try:
        saved = datetime.fromisoformat(str(approved["saved_at"])).timestamp()
    except (KeyError, ValueError):
        raise Refused("the approved dry run has no saved_at time (written before the 24-hour "
                      "rule): run make vacuum-dry again") from None
    age = now - saved
    if age < 0:
        raise Refused(f"the approved dry run is dated in the future ({approved['saved_at']})")
    if age > APPROVED_MAX_AGE_S:
        raise Refused(f"the approved dry run is {age / 3600:.1f} hours old (saved "
                      f"{approved['saved_at']}; at most 24): run make vacuum-dry again")
    return age


def vacuum_allowed(paths: Paths, tables: Sequence[str], approved: Mapping[str, Any],
                   now: float) -> dict[str, Any]:
    """Step 3f: every file VACUUM may delete until now + LOOKAHEAD_S (the independent list
    at that time) is approved or an orphan with 0 rows (named in `aged_orphans`); never a
    removed file (Q3 A), never an orphan with rows. Raises Refused; returns the checked
    list for the job: {"valid_until", "tables": {t: {"paths", "aged_orphans"}}}."""
    until = now + LOOKAHEAD_S
    out: dict[str, Any] = {}
    bad: list[str] = []
    for t in tables:
        want = set(approved["tables"][t]["paths"])
        try:
            ind = fc.vacuum_candidates(paths.table(t), until, RETAIN_HOURS)["files"]
        except ValueError as exc:
            raise Refused(f"the checked list: {t}: {exc}") from None
        aged = []
        for e in ind:
            if e["kind"] == "removed":
                bad.append(f"{t}: removed file {e['path']}")
            elif e["path"] in want:
                continue
            elif e["kind"] == "orphan" and e["rows"] == 0:
                aged.append(e["path"])
            elif e.get("unreadable"):          # never "0 rows": it may have held rows (D4.7)
                bad.append(f"{t}: unreadable orphan {e['path']}")
            else:
                bad.append(f"{t}: {e['kind']} with {e['rows']} rows {e['path']}")
        out[t] = {"paths": sorted(want | set(aged)), "aged_orphans": sorted(aged)}
    if bad:
        raise Refused(f"the checked list: {len(bad)} files VACUUM may delete within "
                      f"{LOOKAHEAD_S // 60} min are neither approved nor an orphan with 0 rows "
                      f"(a removed file never, Q3 A): {bad[:10]}")
    return {"valid_until": until, "tables": out}


def dry_run_rule6(paths: Paths, lake: Path, res: Mapping[str, Any],
                  pinned: Mapping[str, Mapping[str, int]] | None) -> dict[str, Any]:
    """Rule #6 on Delta's dry-run lists: reported, never a failure (owner decision 1)."""
    if pinned is None:
        return {"checked": False, "why": "a copy: rule #6 reads the live lake's pinned cuts"}
    report, conflicts = check_pinned(paths, lake, pinned,
                                     {t: r["paths"] for t, r in res.items()})
    return {"checked": True, "tables": report, "conflicts": conflicts}


# --- backup ----------------------------------------------------------------------------------

def _sha256(f: Path) -> str:
    h = hashlib.sha256()
    with f.open("rb") as fh:
        for chunk in iter(lambda: fh.read(1 << 20), b""):
            h.update(chunk)
    return h.hexdigest()


def _tree_hashes(root: Path) -> dict[str, str]:
    return {str(f.relative_to(root)): _sha256(f) for f in sorted(root.rglob("*"))
            if f.is_file() and not f.name.endswith(".lease")}


def backup(paths: Paths, label: str, now: datetime | None = None) -> dict[str, Any]:
    """Copy lake, checkpoints and status (file times kept, leases left out), then check
    every file's sha256 on the copy."""
    stamp = (now or datetime.now(UTC)).strftime("%Y%m%dT%H%M%SZ")
    dest = paths.data / "backup" / f"{stamp}-{label}"
    if dest.exists():
        raise Refused(f"backup folder {dest} exists")
    ignore = shutil.ignore_patterns("*.lease")
    files = total = 0
    for part in ("lake", "checkpoints", "status"):
        src = paths.data / part
        if not src.exists():
            continue
        shutil.copytree(src, dest / part, copy_function=shutil.copy2, ignore=ignore)
        a, b = _tree_hashes(src), _tree_hashes(dest / part)
        if a != b:
            diff = sorted(set(a.items()) ^ set(b.items()))[:5]
            raise RuntimeError(f"backup of {src} differs from its source: {diff}")
        files += len(a)
        total += sum((src / k).stat().st_size for k in a)
        (dest / f"{part}.sha256").write_text(
            "".join(f"{h}  {k}\n" for k, h in a.items()), encoding="utf-8")
    return {"path": str(dest), "files": files, "bytes": total}


# --- after the job ---------------------------------------------------------------------------

def check_optimize(paths: Paths, lake: Path, tables: Sequence[str],
                   before: dict[str, int | None]) -> tuple[dict[str, Any], list[str]]:
    out: dict[str, Any] = {}
    problems: list[str] = []
    for t in tables:
        p = paths.table(t, lake)
        v0 = before[t]
        if v0 is None:
            continue
        data = fc.data_change_commits(p, v0)
        ops = fc.operations_after(p, v0)
        rows = delta_log.appended_between(p, v0, delta_log.current_version(p)).rows
        missing = fc.missing_referenced(p)
        try:                                  # (d) the stdlib cut readers still work
            st = fc.table_state(p)
            readers = {"version": st.version, "rows": st.rows}
        except (ValueError, OSError, delta_log.DeltaLogError) as exc:
            readers = {"error": str(exc)}
            problems.append(f"{t}: the stdlib readers fail after OPTIMIZE: {exc}")
        out[t] = {"commits": ops, "rows_appended": rows, "missing_files": len(missing),
                  "readers": readers}
        if data or rows or any(o != "OPTIMIZE" for _, o in ops):
            problems.append(f"{t}: OPTIMIZE commits changed data or other commits appeared: "
                            f"{ops}, data commits {data}, rows {rows}")
        if missing:
            problems.append(f"{t}: {len(missing)} files a version lists are gone: {missing[:5]}")
    return out, problems


def dry_run_result(paths: Paths, lake: Path, records: Sequence[dict[str, Any]], now: float
                   ) -> tuple[dict[str, Any], list[str]]:
    """Per table: Delta's list vs the independent list, and the facts the owner sees."""
    tables: dict[str, Any] = {}
    problems: list[str] = []
    for rec in records:
        if rec.get("msg") != "maintenance table" or "files" not in rec:
            continue
        t = rec["table"]
        p = paths.table(t, lake)
        ind = fc.vacuum_candidates(p, now, RETAIN_HOURS)
        live = {unquote(a["path"]) for a in delta_log.live_adds(delta_log.read_commits(p))}
        probs = fc.compare_vacuum_lists(rec["files"], ind, live)
        problems += [f"{t}: {x}" for x in probs]
        files = ind["files"]
        kinds = sorted({e["kind"] for e in files})
        tables[t] = {
            "files": len(rec["files"]), "bytes": sum(e["bytes"] for e in files),
            "kinds": kinds, "eligible": kinds in ([], ["orphan"]),
            "orphans_with_rows": sum(1 for e in files if e["kind"] == "orphan" and e["rows"]),
            "orphans_unreadable": sum(1 for e in files if e.get("unreadable")),
            "oldest": _iso(min((e["mtime"] for e in files), default=None)),
            "newest": _iso(max((e["mtime"] for e in files), default=None)),
            "young_orphans": ind["young_orphans"], "young_removed": ind["young_removed"],
            "dry_run_equals_independent": not probs, "paths": rec["files"],
        }
    return tables, problems


def _iso(t: float | None) -> str | None:
    return None if t is None else datetime.fromtimestamp(t, UTC).isoformat(timespec="seconds")


def check_vacuum(paths: Paths, tables: Sequence[str], approved: dict[str, Any],
                 allowed: Mapping[str, Any], listing_before: dict[str, set[str]],
                 versions_before: dict[str, int | None], dry_run_before: Mapping[str, Any]
                 ) -> tuple[dict[str, Any], list[str]]:
    out: dict[str, Any] = {}
    problems: list[str] = []
    for t in tables:
        p = paths.table(t)
        deleted = listing_before[t] - set(fc._data_files(p))
        want = set(approved["tables"][t]["paths"])
        aged = deleted - want
        checked = set(allowed["tables"][t]["paths"])
        v0 = versions_before[t]
        ops = fc.operations_after(p, -1 if v0 is None else v0)
        missing = fc.missing_referenced(p)
        dry = dry_run_before.get(t)
        out[t] = {"deleted": len(deleted), "approved": len(want), "aged_since_dry_run":
                  sorted(aged), "not_deleted": sorted(want - deleted), "commits": ops,
                  "missing_files": len(missing),
                  "dry_run_before_vacuum": None if dry is None else len(dry)}
        if want - deleted:
            problems.append(f"{t}: approved but not deleted: {sorted(want - deleted)[:5]}")
        if deleted - checked:
            problems.append(f"{t}: deleted but neither approved nor an aged orphan with 0 "
                            f"rows in the checked list: {sorted(deleted - checked)[:5]}")
        if [o for _, o in ops] != ["VACUUM START", "VACUUM END"]:
            problems.append(f"{t}: commits after the VACUUM are {ops}, not START and END")
        if missing:
            problems.append(f"{t}: {len(missing)} files a version lists are gone: {missing[:5]}")
    return out, problems


# --- the run ---------------------------------------------------------------------------------

def run(op: str, tables: Sequence[str], ops: Ops, paths: Paths, *, lake: Path | None = None,
        backup_label: str | None = None, approved: dict[str, Any] | None = None,
        token: str | None = None) -> Report:
    """Steps 1-7 (module docstring)."""
    live = lake is None
    target = paths.lake if live else Path(lake)
    rep = Report(op, token or new_token(op), list(tables), str(target))
    container_lake = "/data/lake"
    allowed: dict[str, Any] = {}
    age_h: float | None = None
    try:
        if not live:
            if (target.resolve() == paths.lake.resolve()
                    or paths.data.resolve() not in target.resolve().parents):
                raise Refused(f"--lake {target} must be a copy under {paths.data}/, not the "
                              "live lake")
            container_lake = "/data/" + str(target.resolve().relative_to(paths.data.resolve()))
        if op in PROTECTION_CHECKED_OPS and (
                problems := lp.unprotected({t: paths.table(t, target) for t in tables})):
            raise Refused(lp.refusal(f"make {op}", problems))
        if op == "vacuum":
            if not live:
                raise Refused("a real VACUUM runs on the live lake only: rule #6 reads the "
                              "live lake's pinned cuts")
            if approved is None:
                raise Refused("make vacuum needs the approved dry-run file (APPROVED=...)")
            age_h = round(approved_age(approved, ops.now()) / 3600, 2)
            bad = [t for t in tables if not approved["tables"].get(t, {}).get("eligible")]
            if bad:
                raise Refused(f"tables {bad} are not eligible in the approved dry run "
                              "(not only orphans, or not in it)")
        if live:
            if ops.job_running():
                raise Refused(f"the streaming job ({JOB}) is running: make spark-stop first")
            take_leases(paths, rep.token, ops, rep, op)
            try:
                rep.preconditions = preconditions(op, paths, ops.read_state())
                if op == "vacuum" and approved is not None:
                    rep.preconditions["approved_age_hours"] = age_h
                    rep.preconditions["rule6"] = vacuum_rule6(
                        paths, tables, approved, rep.preconditions["pinned"], ops.now())
                    allowed = vacuum_allowed(paths, tables, approved, ops.now())
                    rep.preconditions["checked_list"] = {
                        "valid_until": _iso(allowed["valid_until"]),
                        "aged_orphans": {t: v["aged_orphans"]
                                         for t, v in allowed["tables"].items()}}
                if ops.job_running():
                    raise Refused(f"the streaming job ({JOB}) started meanwhile")
            except Refused:
                release_leases(paths, rep.token, rep)
                raise
            if backup_label:
                try:
                    rep.backup = backup(paths, backup_label)
                except Refused:
                    release_leases(paths, rep.token, rep)
                    raise
    except Refused as exc:
        rep.refused = str(exc)
        rep.exit_code = EXIT_REFUSED
        return rep
    if op == "backup":
        if rep.backup is None:
            rep.refused, rep.exit_code = "--op backup needs --backup LABEL", EXIT_REFUSED
        if live:
            release_leases(paths, rep.token, rep)
        return rep
    before = {t: delta_log.current_version(paths.table(t, target)) for t in tables}
    listing = {t: set(fc._data_files(paths.table(t, target))) for t in tables}
    if op == "vacuum":
        checked = paths.data / "status" / f"vacuum-allowed-{rep.token}.json"
        checked.parent.mkdir(parents=True, exist_ok=True)
        checked.write_text(json.dumps({
            "token": rep.token, "valid_until": allowed["valid_until"],
            "tables": {t: v["paths"] for t, v in allowed["tables"].items()}}, indent=1),
            encoding="utf-8")
        code, output = ops.run_job(op, tables, container_lake, rep.token,
                                   allowed="/data/" + checked.relative_to(paths.data).as_posix())
    else:
        code, output = ops.run_job(op, tables, container_lake, rep.token)
    rep.job_exit = code
    rep.job = job_lines(output)
    ended = code == TIMED_OUT
    if ended:
        rep.problems.append(f"{op} was not done in time and was ended. It only reads: run it again")
    elif code != EXIT_OK:
        why = [r.get("error") for r in rep.job if r.get("msg") == "maintenance refused"]
        rep.problems.append(f"the maintenance job exited {code}" + (f": {why}" if why else ""))
    else:
        if op == "optimize":
            rep.checks, rep.problems = check_optimize(paths, target, tables, before)
        elif op == "vacuum-dry":
            res, rep.problems = dry_run_result(paths, target, rep.job, ops.now())
            rule6 = dry_run_rule6(paths, target, res,
                                  rep.preconditions.get("pinned") if live else None)
            rep.checks = {"tables": {t: {k: v for k, v in r.items() if k != "paths"}
                                     for t, r in res.items()}, "rule6": rule6}
            saved = paths.data / "status" / f"vacuum-dry-{datetime.now(UTC):%Y%m%dT%H%M%SZ}.json"
            saved.parent.mkdir(parents=True, exist_ok=True)
            saved.write_text(json.dumps({"token": rep.token, "saved_at": _iso(ops.now()),
                                         "lake": str(target),
                                         "retain_hours": RETAIN_HOURS, "tables": res,
                                         "rule6": rule6, "problems": rep.problems},
                                        indent=1, default=str),
                             encoding="utf-8")
            rep.saved = str(saved)
        elif op == "vacuum" and approved is not None:
            dry = {r["table"]: r.get("dry_run_before") for r in rep.job
                   if r.get("msg") == "maintenance table" and "table" in r}
            rep.checks, rep.problems = check_vacuum(paths, tables, approved, allowed, listing,
                                                    before, dry)
        if op in ("optimize", "vacuum") and not rep.problems:
            c2, out2 = ops.run_job("check-versions", tables, container_lake, rep.token)
            lines = job_lines(out2)
            rep.checks["check_versions"] = [
                {k: r.get(k) for k in ("table", "versions_checked", "mismatch_count")}
                for r in lines if r.get("msg") == "maintenance table"]
            ended = c2 == TIMED_OUT
            if ended:
                rep.problems.append(f"{op} itself is done, but the check of the old versions was "
                                    "not done in time and was ended. Nothing says that a version "
                                    "is damaged, and nothing says that none is")
            elif c2 != EXIT_OK:
                rep.problems.append(f"check-versions exited {c2}: "
                                    f"{[r.get('failures') for r in lines if r.get('failures')]}")
    if rep.problems:
        rep.exit_code = EXIT_FAILED
        if live and ended:
            release_leases(paths, rep.token, rep)
        elif live:
            rep.leases = "kept (a check failed: look, then re-run the same command)"
    elif live:
        release_leases(paths, rep.token, rep)
    return rep


# --- log-protect and log-check (Phase 4 slice 1, plan 5.8) -----------------------------------

def log_paths(lake: Path | None, live: Paths | None = None) -> tuple[Paths, str, bool]:
    """(the data folder to work in, the lake's path inside the container, live?) for
    log-protect and log-check. A copy is `<folder>/lake` under data/, never the live lake;
    its own checkpoints and leases sit beside it (plan M1, M2)."""
    live = live or Paths()
    if lake is None:
        return live, "/data/lake", True
    lake = Path(lake)
    if lake.resolve() == live.lake.resolve() or live.data.resolve() not in lake.resolve().parents:
        raise Refused(f"--lake {lake} must be a copy under {live.data}/, not the live lake")
    if lake.name != "lake":
        raise Refused(f"--lake {lake}: a copy's lake folder is named 'lake', with the copy's "
                      "checkpoints/ beside it")
    rel = lake.resolve().relative_to(live.data.resolve()).as_posix()
    return Paths(lake.parent), f"/data/{rel}", False


def log_check(paths: Paths, tables: Sequence[str]) -> tuple[dict[str, Any], int]:
    """`make log-check`: per table its newest version, completeness and the property, read
    from the JSON log only. Exit 0 only when every table is complete and protected. Temp
    files in a log (an interrupted write's) are listed and counted, never a failure (owner,
    2026-12-18)."""
    rep = {t: lp.table_report(paths.table(t)) for t in tables}
    ok = all(r["complete"] and r["protected"] for r in rep.values())
    temp = {t: r["temp_files"] for t, r in rep.items() if r["temp_files"]}
    return {"lake": str(paths.lake), "tables": rep,
            "complete": sum(1 for r in rep.values() if r["complete"]),
            "protected": sum(1 for r in rep.values() if r["protected"]),
            "of": len(rep), "temp_files": sum(len(v) for v in temp.values()),
            "temp_files_by_table": temp}, EXIT_OK if ok else EXIT_FAILED


def check_log_protect(paths: Paths, tables: Sequence[str], todo: Sequence[str],
                      before: Mapping[str, int], meta_before: Mapping[str, dict[str, Any]]
                      ) -> tuple[dict[str, Any], list[str]]:
    """The checks after the job (plan 5.8, step 1), from the JSON logs."""
    out: dict[str, Any] = {}
    problems: list[str] = []
    for t in tables:
        p = paths.table(t)
        r = lp.table_report(p)
        newest = r["newest"] if r["newest"] is not None else -1
        added = newest - before[t]
        rec: dict[str, Any] = {"version_before": before[t], "version_after": newest,
                               "new_commits": added, "altered_now": t in todo,
                               "complete": r["complete"], "property": r["property"],
                               "protect_commits": r["protect_commits"]}
        if not r["complete"]:
            problems.append(f"{t}: JSON log not complete: {r['problem']}")
        if not r["protected"]:
            problems.append(f"{t}: not protected: the property reads {r['property']!r}")
        if r["complete"] and len(r["protect_commits"] or []) != 1:
            problems.append(f"{t}: {len(r['protect_commits'] or [])} commits set the property, "
                            f"not 1: {r['protect_commits']}")
        if t in todo:
            if added != 1:
                problems.append(f"{t}: {added} new commits, not exactly 1")
            else:
                why = lp.protect_commit_problems(meta_before[t], lp.read_actions(p, newest))
                rec["commit_problems"] = why
                problems += [f"{t}: version {newest}: {w}" for w in why]
        elif added != 0:
            problems.append(f"{t}: {added} new commits on a table that was protected already")
        out[t] = rec
    return {"tables": out}, problems


def run_log_protect(tables: Sequence[str], ops: Ops, paths: Paths, container_lake: str, *,
                    live: bool, backup_label: str | None = None,
                    token: str | None = None) -> Report:
    """`make log-protect` (module docstring). `paths` is the live data folder or a copy's."""
    rep = Report("log-protect", token or new_token("log-protect"), list(tables), str(paths.lake))
    try:
        if backup_label and not live:
            raise Refused("BACKUP= copies the live lake; a copy needs none")
        if not paths.checkpoint.is_dir():
            raise Refused(f"no streaming checkpoint at {paths.checkpoint}: a copy needs the "
                          "lake's checkpoints/ beside it (plan M1)")
        if ops.job_running():
            raise Refused(f"the streaming job ({JOB}) is running: make spark-stop first")
        take_leases(paths, rep.token, ops, rep, "log-protect")
        try:
            # first: preconditions() reads rows through read_commits, which refuses an
            # incomplete log with an exception, not a refusal
            logs = {t: lp.table_report(paths.table(t)) for t in TABLES}
            seen = {t: {k: r[k] for k in ("newest", "complete", "property", "problem")}
                    for t, r in logs.items()}
            bad = {t: r["problem"] or "no table" for t, r in logs.items()
                   if r["problem"] or r["newest"] is None}
            if bad:
                raise Refused(f"JSON logs not complete or not readable: {bad}. Protection "
                              "can no longer give those commits back: STOP and decide")
            rep.preconditions = preconditions("log-protect", paths, ops.read_state())
            rep.preconditions["logs"] = seen
            if ops.job_running():
                raise Refused(f"the streaming job ({JOB}) started meanwhile")
        except Refused:
            release_leases(paths, rep.token, rep)
            raise
        if backup_label:
            try:
                rep.backup = backup(paths, backup_label)
            except Refused:
                release_leases(paths, rep.token, rep)
                raise
    except Refused as exc:
        rep.refused = str(exc)
        rep.exit_code = EXIT_REFUSED
        return rep
    before = {t: int(logs[t]["newest"]) for t in tables}
    todo = [t for t in tables if not logs[t]["protected"]]
    meta_before = {t: lp.metadata_at(paths.table(t), before[t])[1] for t in todo}
    rep.checks["todo"] = todo
    if todo:
        code, output = ops.run_job("log-protect", todo, container_lake, rep.token)
        rep.job_exit = code
        rep.job = job_lines(output)
        if code != EXIT_OK:
            why = [r.get("error") or r.get("failures") for r in rep.job
                   if r.get("msg") in ("maintenance refused", "maintenance done")]
            rep.problems.append(f"the maintenance job exited {code}" + (f": {why}" if why else ""))
    checks, problems = check_log_protect(paths, tables, todo, before, meta_before)
    rep.checks.update(checks)
    rep.problems += problems
    if rep.problems:
        rep.exit_code = EXIT_FAILED
        rep.leases = "kept (a check failed: look, then run make log-protect again)"
    else:
        release_leases(paths, rep.token, rep)
    return rep


def docker_ops(paths: Paths) -> Ops:
    from e2e import docker_ops as d

    def running() -> bool:
        st = d.container_state(JOB)
        return st.exists and st.status == "running"

    def job(op: str, tables: Sequence[str], lake: str, token: str,
            allowed: str | None = None) -> tuple[int, str]:
        try:
            r = d.run_maintenance_job(op, tables, lake, token, RETAIN_HOURS, allowed)
        except d.TimedOut as exc:
            if op not in READ_ONLY_OPS:
                raise
            d.stop_maintenance_job(token)              # raises if the container does not stop
            print(f"{op}: {exc}\nIts container is stopped.", file=sys.stderr)
            return TIMED_OUT, ""
        out = r.stdout + r.stderr
        sys.stderr.write(out)
        return r.returncode, out

    rp = ReplayPaths(checkpoint=paths.checkpoint, control=paths.table("control"))
    return Ops(running, lambda: d.service_running("spark-batch"), job,
               lambda: read_state(rp))


def main(argv: list[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="OPTIMIZE / VACUUM the lake (slice 6a)")
    p.add_argument("--op", required=True, choices=OPS)
    p.add_argument("--tables", default="", help="comma-separated names (default per op)")
    p.add_argument("--lake", type=Path, default=None, help="a COPY under data/ (trial)")
    p.add_argument("--backup", default=None, help="label of a dated copy taken first")
    p.add_argument("--approved", type=Path, default=None, help="the dry-run file (vacuum)")
    p.add_argument("--confirm", action="store_true",
                   help="required for --op vacuum and --op log-protect")
    a = p.parse_args(argv)
    tables = [t.strip() for t in a.tables.split(",") if t.strip()] or list(DEFAULT_TABLES[a.op])
    if a.op in ("log-protect", "log-check"):
        return main_log(a.op, tables, a.lake, a.backup, a.confirm)
    if a.op == "backup" and (a.lake is not None or not a.backup):
        p.error("--op backup copies the live lake: it needs --backup LABEL and no --lake")
    if (not tables and a.op != "backup") or any(t not in TABLES for t in tables):
        p.error(f"--tables: one or more of {', '.join(TABLES)}")
    if a.op == "vacuum" and not a.confirm:
        print("make vacuum deletes files: it needs CONFIRM=1 and APPROVED=<dry-run file>",
              file=sys.stderr)
        return EXIT_REFUSED
    approved = json.loads(a.approved.read_text(encoding="utf-8")) if a.approved else None
    paths = Paths()
    rep = run(a.op, tables, docker_ops(paths), paths, lake=a.lake, backup_label=a.backup,
              approved=approved)
    print("MAINTENANCE " + json.dumps(asdict(rep), sort_keys=True, default=str))
    return rep.exit_code


def main_log(op: str, tables: Sequence[str], lake: Path | None, backup_label: str | None,
             confirm: bool) -> int:
    """log-protect (needs --confirm) and log-check (read-only)."""
    if bad := [t for t in tables if t not in TABLES]:
        print(f"--tables: unknown {bad}; one or more of {', '.join(TABLES)}", file=sys.stderr)
        return EXIT_REFUSED
    try:
        paths, container_lake, live = log_paths(lake)
    except Refused as exc:
        print(f"refused: {exc}", file=sys.stderr)
        return EXIT_REFUSED
    if op == "log-check":
        rep, code = log_check(paths, tables)
        print("LOGCHECK " + json.dumps(rep, sort_keys=True, default=str))
        return code
    if not confirm:
        print("make log-protect writes one commit per table: it needs CONFIRM=1",
              file=sys.stderr)
        return EXIT_REFUSED
    rep2 = run_log_protect(tables, docker_ops(paths), paths, container_lake, live=live,
                           backup_label=backup_label)
    print("MAINTENANCE " + json.dumps(asdict(rep2), sort_keys=True, default=str))
    return rep2.exit_code


if __name__ == "__main__":
    sys.exit(main())
