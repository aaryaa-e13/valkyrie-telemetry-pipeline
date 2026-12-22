"""smoke-faults evidence and judges (Phase 2 slice 6, D2.6; Phase 3 slice 5, D3.10).

Two parts, both laptop side (the job is DOWN when most of this runs):
  * read-only readers of the Delta tables and Spark checkpoints under ./data:
    live files from the Delta log (JSON commits from version 0), rows from their
    `numRecords` stats, selected columns of live files with pyarrow, and ORPHAN
    data files (on disk, referenced by no `add` in any commit; condition K3:
    counted, never deleted);
  * pure judges for "the fault fired where claimed" (F4) and the exact outcome
    after the restart (F3). Every judge returns a list of problems; empty = OK.

Not Spark: a different reader of the same Delta log, so it is also an
independent check of what Spark wrote.
"""

from __future__ import annotations

import json
import re
from collections.abc import Iterable, Mapping
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import Any
from urllib.parse import unquote

from common.delta_log import live_adds, read_commits

SILVER_POINTS = ("after_read", "after_dlq", "after_late", "after_silver", "after_resolutions",
                 "after_control")
# Phase 4 slice 5b (D4.5): points that run with the bad-first pair P (`--pair`); for
# after_resolutions it is implied (that point needs resolutions to fire).
PAIR_POINTS = ("after_silver", "after_resolutions")
REPLAY_POINTS = ("replay_after_start", "replay_after_data", "replay_after_resolutions")
GOLD_POINTS = ("gold_after_first_table", "gold_after_tables")
LOG_FILE_RE = re.compile(r"^\d{20}\.(json|crc|checkpoint.*\.parquet)$|^_last_checkpoint$")


# --- Delta tables on the host (read-only) -------------------------------------------------

@dataclass(frozen=True)
class TableState:
    version: int | None
    rows: int
    live_files: int
    orphan_files_empty: int       # 0-row data files no commit references (normal: see D2.6)
    orphan_files_with_rows: int   # a killed write would leave these
    orphan_rows: int
    log_other_files: list[str]    # e.g. temp files of an unfinished commit
    # Phase 4 (D4.7): orphans whose Parquet footer does not read (a write stopped before the
    # footer: 0 bytes, or cut short). Their own count, never "0 rows": they may have held rows.
    orphan_files_unreadable: int = 0
    unreadable_orphans: tuple[str, ...] = ()

    def as_dict(self) -> dict[str, Any]:
        d = asdict(self)
        d["unreadable_orphans"] = list(self.unreadable_orphans)
        return d


def _parquet_rows(f: Path) -> int:
    import pyarrow.parquet as pq

    return int(pq.read_metadata(f).num_rows)


def _orphan_rows(f: Path) -> int | None:
    """Rows of an ORPHAN file (no commit names it), or None if its footer does not read.
    Only for orphans: a file a commit names goes through `_check_named`, never here.

    A damaged file raises ValueError (pyarrow's ArrowInvalid is one: 0 bytes, or cut short)
    or an OSError without an errno (a footer that does not parse). An OSError with an errno
    is a system problem (no permission, a disk error, too many open files), not a damaged
    file: it is raised (owner, 2026-12-22). Nothing here imports pyarrow: the Spark image has
    none, and the Spark tests put their own reader in `_parquet_rows`' place."""
    try:
        return _parquet_rows(f)
    except OSError as exc:
        if exc.errno is not None:
            raise
        return None
    except ValueError:
        return None


def _check_named(table: Path, rel: str, f: Path, size: int | None) -> None:
    """A file a commit names must be whole: never excused as unreadable. Raises ValueError if
    it has 0 bytes (no Parquet file has) or a size other than its commit records."""
    n = f.stat().st_size
    if n == 0 or (size is not None and n != int(size)):
        raise ValueError(f"{table}: {rel}: a file a commit names has {n} bytes on disk, its "
                         f"commit records {size}: only orphans may be unreadable")


def table_state(path: Path) -> TableState:
    """Rows and orphans of one Delta table. Raises ValueError if commit 0 is gone, or if a
    file a commit names is not whole (`_check_named`). An orphan whose footer does not read
    is counted as unreadable, with its name; it never counts as empty."""
    log = path / "_delta_log"
    if not log.is_dir():
        return TableState(None, 0, 0, 0, 0, 0, [])
    commits = read_commits(path)
    if not commits or commits[0][0] != 0:
        raise ValueError(f"{path}: JSON commit 0 is missing; cannot list every add")
    adds = live_adds(commits)
    rows = sum(int(json.loads(a["stats"])["numRecords"]) for a in adds)
    named = {unquote(a["add"]["path"]): a["add"].get("size")
             for _, acts in commits for a in acts if "add" in a}
    empty = with_rows = orphan_rows = 0
    unreadable: list[str] = []
    for f in sorted(path.rglob("*.parquet")):
        if "_delta_log" in f.parts:
            continue
        rel = str(f.relative_to(path))
        if rel in named:
            _check_named(path, rel, f, named[rel])
            continue
        n = _orphan_rows(f)
        if n is None:
            unreadable.append(rel)
        elif n == 0:
            empty += 1
        else:
            with_rows += 1
            orphan_rows += n
    other = sorted(f.name for f in log.iterdir() if f.name != "_staged_commits"
                   and not LOG_FILE_RE.match(f.name) and not f.name.startswith("."))
    staged = log / "_staged_commits"           # Delta 4.x; empty unless a commit is in flight
    if staged.is_dir():
        other += sorted(f"_staged_commits/{f.name}" for f in staged.iterdir())
    hidden_tmp = sorted(f.name for f in log.iterdir()
                        if f.name.startswith(".") and not f.name.endswith(".crc"))
    return TableState(commits[-1][0], rows, len(adds), empty, with_rows, orphan_rows,
                      other + hidden_tmp, len(unreadable), tuple(unreadable))


def live_rows(path: Path, columns: Iterable[str]) -> list[dict[str, Any]]:
    """Selected columns of every live row (pyarrow over the Delta log's live files)."""
    import pyarrow.parquet as pq

    cols = list(columns)
    out: list[dict[str, Any]] = []
    for a in live_adds(read_commits(path)):
        f = path / unquote(a["path"])
        have = [c for c in cols if c in pq.read_schema(f).names]   # older files: fewer columns
        for r in pq.read_table(f, columns=have).to_pylist():
            out.append({c: r.get(c) for c in cols})                # missing -> None, as Delta
    return out


def lake_state(paths: Mapping[str, Path]) -> dict[str, dict[str, Any]]:
    return {name: table_state(p).as_dict() for name, p in paths.items()}


def deltas(before: Mapping[str, Mapping[str, Any]],
           after: Mapping[str, Mapping[str, Any]]) -> dict[str, dict[str, int]]:
    """K2/K3: change of rows and orphans per table. `orphan_files_unreadable` (D4.7) is listed
    only where it changed; evidence written before that count existed reads as 0."""
    keys = ("rows", "orphan_files_empty", "orphan_files_with_rows", "orphan_rows")
    out = {t: {k: int(after[t][k]) - int(before[t][k]) for k in keys} for t in after}
    for t, d in out.items():
        new, old = (int(s[t].get("orphan_files_unreadable") or 0) for s in (after, before))
        if new != old:
            d["orphan_files_unreadable"] = new - old
    return out


def checkpoint_batch(cp: Path, n: int) -> dict[str, bool]:
    return {"offsets": (cp / "offsets" / str(n)).is_file(),
            "commits": (cp / "commits" / str(n)).is_file()}


def newest_batch(d: Path) -> int | None:
    ids = [int(f.name) for f in d.iterdir() if f.name.isdigit()] if d.is_dir() else []
    return max(ids) if ids else None


def log_records(lines: Iterable[str], msg_prefix: str) -> list[dict[str, Any]]:
    """JSON log records whose msg starts with `msg_prefix`, in order."""
    out = []
    for line in lines:
        line = line.strip()
        if not line.startswith("{"):
            continue
        try:
            rec = json.loads(line)
        except ValueError:
            continue
        if str(rec.get("msg", "")).startswith(msg_prefix):
            out.append(rec)
    return out


# --- F4: did the fault fire where claimed? -------------------------------------------------

def fired_problems(point: str, marker: dict[str, Any] | None, killed_logs: list[str],
                   exit_code: int | None, oom_killed: bool) -> list[str]:
    """F4 pieces 1-3: marker, log line, exit code 137 without OOM, no fallback.

    Silver points: the marker names batch N and both kinds of rows (`after_dlq` also
    DLQ rows). Replay and gold points: the marker names the process and the id (the
    replay id, or the gold run id) and the log line carries the same id."""
    p: list[str] = []
    if marker is None:
        return [f"no marker for {point}: the hook never reached its point"]
    if marker.get("point") != point:
        p.append(f"marker names point {marker.get('point')!r}, expected {point!r}")
    if point in SILVER_POINTS:
        n = marker.get("batch_id")
        if not (marker.get("late_rows", 0) > 0 and marker.get("ontime_rows", 0) > 0):
            p.append(f"batch {n} did not hold both late and on-time rows: {marker}")
        if point == "after_dlq" and not marker.get("dlq_rows", 0) > 0:
            p.append(f"batch {n} held no DLQ rows: {marker}")
        if point == "after_resolutions" and not marker.get("resolutions", 0) > 0:
            p.append(f"batch {n} wrote no resolutions: {marker}")
        reached = [r for r in log_records(killed_logs, "FAULT REACHED")
                   if r.get("point") == point and r.get("batch_id") == n]
        label = f"batch={n}"
    else:
        want = "replay" if point in REPLAY_POINTS else "gold"
        ident = marker.get("id")
        if marker.get("process") != want or ident is None:
            p.append(f"marker process {marker.get('process')!r} id {ident!r}, expected "
                     f"{want!r} with an id")
        reached = [r for r in log_records(killed_logs, "FAULT REACHED")
                   if r.get("point") == point and r.get("id") == ident]
        label = f"id={ident}"
    if len(reached) != 1:
        p.append(f"{len(reached)} 'FAULT REACHED point={point} {label}' log lines (want 1)")
    if log_records(killed_logs, "FAULT FALLBACK"):
        p.append("the hook killed itself (FAULT FALLBACK): no external kill arrived")
    if not log_records(killed_logs, "FAULT INJECTION ACTIVE"):
        p.append("the killed process never logged FAULT INJECTION ACTIVE")
    if exit_code != 137:
        p.append(f"container exit code {exit_code}, expected 137 (SIGKILL)")
    if oom_killed:
        p.append("container was OOM-killed, not killed by smoke-faults")
    return p


DOWN_EXPECT = {  # point -> (B in late, C in silver, control row N)
    "after_read": (False, False, False),
    "after_dlq": (False, False, False),         # only the DLQ holds batch N (dlq_problems)
    "after_late": (True, False, False),
    "after_silver": (True, True, False),
    "after_resolutions": (True, True, False),     # Phase 4 slice 5b
    "after_control": (True, True, True),
}


def down_state_problems(point: str, n: int, query_id: str, b_ids: set[str], c_ids: set[str],
                        late: list[dict[str, Any]], silver: list[dict[str, Any]],
                        control: list[dict[str, Any]], batch_files: Mapping[str, bool]
                        ) -> list[str]:
    """The table state while the job is down (F4 item 4)."""
    want_late, want_silver, want_ctl = DOWN_EXPECT[point]
    p: list[str] = []
    late_b = {r["event_id"] for r in late if r["event_id"] in b_ids}
    late_b_n = {r["event_id"] for r in late if r["event_id"] in b_ids
                and r["silver_query_id"] == query_id and r["silver_batch_id"] == n}
    silver_c = {r["event_id"] for r in silver if r["event_id"] in c_ids}
    silver_c_n = {r["event_id"] for r in silver if r["event_id"] in c_ids
                  and r["silver_query_id"] == query_id and r["silver_batch_id"] == n}
    ctl_n = [r for r in control if r["silver_query_id"] == query_id and r["batch_id"] == n]
    if want_late and late_b_n != b_ids:
        p.append(f"late holds {len(late_b_n)} of {len(b_ids)} B ids from batch {n} (want all)")
    if not want_late and late_b:
        p.append(f"late already holds {len(late_b)} B ids (want none)")
    if want_silver and silver_c_n != c_ids:
        p.append(f"silver holds {len(silver_c_n)} of {len(c_ids)} C ids from batch {n} "
                 "(want all)")
    if not want_silver and silver_c:
        p.append(f"silver already holds {len(silver_c)} C ids (want none)")
    if len(ctl_n) != (1 if want_ctl else 0):
        p.append(f"{len(ctl_n)} control rows for batch {n} (want {1 if want_ctl else 0})")
    if not batch_files.get("offsets"):
        p.append(f"silver offsets/{n} is missing (batch {n} was never planned?)")
    if batch_files.get("commits"):
        p.append(f"silver commits/{n} exists: the batch completed, the kill came too late")
    return p


# --- F3: the outcome after the restart ---------------------------------------------------

def guard_problems(point: str, n: int, silver_guard: dict[str, Any] | None,
                   bronze_guard: dict[str, Any] | None) -> list[str]:
    """The restarted process's start-up guards: exact (T, C, P) per point."""
    p: list[str] = []
    want_txn = n if point == "after_control" else n - 1
    if silver_guard is None:
        p.append("no silver 'start-up state' line after the restart")
    else:
        got = (silver_guard.get("mode"), silver_guard.get("control_txn"),
               silver_guard.get("checkpoint_committed"), silver_guard.get("checkpoint_planned"))
        if got != ("resume", want_txn, n - 1, n):
            p.append(f"silver guard (mode, T, C, P) = {got}, expected "
                     f"('resume', {want_txn}, {n - 1}, {n})")
    if bronze_guard is None or bronze_guard.get("mode") != "resume":
        p.append(f"bronze guard did not resume: {bronze_guard}")
    return p


DlqKey = tuple[str, Any]          # ("id", event_id) or ("off", (partition, offset))


def dlq_batch_problems(n: int, query_id: str, dlq: list[dict[str, Any]],
                       want: Mapping[DlqKey, str]) -> list[str]:
    """The DLQ rows of batch N are exactly `want` (key -> reason_code): E's rows for
    after_dlq (written by the killed attempt), none for the other silver points."""
    got: dict[DlqKey, str] = {}
    for r in dlq:
        if r.get("silver_query_id") != query_id or r.get("silver_batch_id") != n:
            continue
        k: DlqKey = (("id", r["event_id"]) if r.get("key_kind") == "event_id"
                     else ("off", (r["kafka_partition"], r["kafka_offset"])))
        if k in got:
            return [f"DLQ key {k} twice in batch {n}"]
        got[k] = r.get("reason_code")
    if got == dict(want):
        return []
    missing = sorted(set(want) - set(got), key=str)[:10]
    extra = sorted(set(got) - set(want), key=str)[:10]
    wrong = sorted((k for k in set(want) & set(got) if want[k] != got[k]), key=str)[:10]
    return [f"DLQ rows of batch {n}: {len(got)}, want {len(want)}; missing {missing}, "
            f"extra {extra}, other reason {wrong}"]


def control_row_problems(point: str, row: dict[str, Any] | None, n_b: int, n_c: int,
                         n_a: int, wm_expected: Any,
                         dlq: tuple[int, int] = (0, 0),
                         reject_counts: Mapping[str, int] | None = None) -> list[str]:
    """Control row of batch N: deterministic fields, and which attempt wrote it.

    `dlq` = (keyless k1, keyed k2) rows of batch N (E for after_dlq, else 0, 0). The DLQ
    is written before late: by the re-run for after_read, by the killed attempt for
    every later point; after_control's row itself is the killed attempt's."""
    if row is None:
        return ["no control row for the faulted batch after the restart"]
    k1, k2 = dlq
    want: dict[str, Any] = {
        "late_rows": n_b, "ontime_rows": n_c + n_a, "in_initial_snapshot": False,
        "late_dup_of_silver": 0, "dup_of_late": 0,
        # Phase 3 (D3.4)
        "keyless_rows": k1, "rejected_rows": k2, "rejected_dup_of_accepted": 0,
        "dup_of_dlq": 0, "late_dup_of_dlq": 0,
        "reject_counts": dict(reject_counts or {})}
    if point in ("after_read", "after_dlq", "after_control"):
        # after_read / after_control: every insert by the attempt that wrote the row;
        # after_dlq: the re-run finds only the DLQ rows already there
        want.update(late_inserted_this_attempt=n_b, inserted_this_attempt=n_c)
    elif point == "after_late":                      # replay: late already there
        want.update(late_inserted_this_attempt=0, inserted_this_attempt=n_c)
    else:                                            # after_silver: both already there
        want.update(late_inserted_this_attempt=0, inserted_this_attempt=0)
    dlq_by_rerun = point == "after_read"
    dlq_by_writer = point in ("after_read", "after_control")
    want.update(
        dlq_keyless_inserted_this_attempt=k1 if dlq_by_writer else 0,
        dlq_keyless_already_present=0 if dlq_by_writer or dlq_by_rerun else k1,
        dlq_keyed_inserted_this_attempt=k2 if dlq_by_writer else 0,
        dlq_keyed_already_present=0 if dlq_by_writer or dlq_by_rerun else k2)
    got = {**row, "reject_counts": dict(row.get("reject_counts") or {})}
    p = [f"control row {k} = {got.get(k)!r}, expected {v!r}" for k, v in want.items()
         if got.get(k) != v]
    if wm_expected is not None and row.get("watermark_used") != wm_expected:
        p.append(f"control row watermark_used {row.get('watermark_used')} != "
                 f"max(m_k, k < N) - W = {wm_expected}")
    return p


def resolution_problems(n: int, query_id: str, rows: list[dict[str, Any]], want: set[str],
                        table: str = "late") -> list[str]:
    """Phase 4 slice 5b: the resolutions batch N wrote (resolved_query_id / resolved_batch_id)
    are exactly one `valid_copy` row per id in `want`, resolved_to `table`, no replay id."""
    mine = [r for r in rows if r.get("resolved_query_id") == query_id
            and r.get("resolved_batch_id") == n]
    got: dict[str, int] = {}
    p: list[str] = []
    for r in mine:
        got[r["event_id"]] = got.get(r["event_id"], 0) + 1
        shape = (r.get("dlq_key"), r.get("resolved_by"), r.get("resolved_to"), r.get("replay_id"))
        if shape != (f"id:{r['event_id']}", "valid_copy", table, None):
            p.append(f"resolution {shape} of batch {n}, want (id:<event_id>, valid_copy, "
                     f"{table}, None)")
    twice = sorted(e for e, k in got.items() if k > 1)
    if twice:
        p.append(f"{len(twice)} ids resolved twice by batch {n}: {twice[:5]}")
    if set(got) != want:
        p.append(f"batch {n} resolved {len(got)} ids, want {len(want)}: missing "
                 f"{sorted(want - set(got))[:5]}, extra {sorted(set(got) - want)[:5]}")
    return p


def run_problems(name: str, report: dict[str, Any], expect: str, n_ids: int) -> list[str]:
    """verify's report for run A ('silver', kept from its first send), B ('late') or C."""
    sv = report.get("silver") or {}
    p: list[str] = []
    if report.get("result") != "PASS":
        p.append(f"{name}: verify {report.get('result')}: {report.get('notes')}")
    if sv.get("found_unique_ids") != n_ids or sv.get("duplicate_rows") != 0:
        p.append(f"{name}: silver ∪ late has {sv.get('found_unique_ids')}/{n_ids} ids, "
                 f"{sv.get('duplicate_rows')} duplicate rows")
    s, lt = sv.get("silver_found_ids"), sv.get("late_found_ids")
    if (expect == "late" and (s, lt) != (0, n_ids)) or \
            (expect == "silver" and (s, lt) != (n_ids, 0)):
        p.append(f"{name}: |S| {s}, |L| {lt}; expected all {n_ids} in {expect}")
    if expect == "silver" and sv.get("rows_from_this_send") != n_ids:
        p.append(f"{name}: {sv.get('rows_from_this_send')} of {n_ids} kept rows are from this "
                 "send (A: the first send's copies must stay)")
    v = (sv.get("oracle") or {}).get("verdicts") or {}
    for rule in ("R6a", "R6b", "R6c", "R6d", "R4", "R5"):
        if v.get(rule) == "FAIL":
            p.append(f"{name}: {rule} FAIL")
    if not (sv.get("consistency") or {}).get("checkable"):
        p.append(f"{name}: consistency not checkable: {(sv.get('consistency') or {})}")
    return p


def classify_bronze(n: int, files: Mapping[str, bool], txn: int | None) -> str:
    """inside_bronze outcome: 'i' planned not in Delta, 'ii' in Delta not committed,
    'iii' too late (commits/N exists), or 'unknown'."""
    if not files.get("offsets"):
        return "unknown"
    if files.get("commits"):
        return "iii"
    if txn == n - 1:
        return "i"
    if txn == n:
        return "ii"
    return "unknown"


# --- slice 5: replay points ----------------------------------------------------------------

CUT_KEYS = ("silver", "late", "dlq", "resolutions")


def cut_of(row: Mapping[str, Any]) -> dict[str, int | None]:
    return {k: row.get(f"{k}_version") for k in CUT_KEYS}


def replay_down_problems(point: str, rid: str, replays: list[dict[str, Any]],
                         lease_holder: str | None, versions: Mapping[str, int | None],
                         replayed: set[str], resolved: set[str], sea_ids: set[str]
                         ) -> list[str]:
    """F4 piece 4 for a replay point, read while the replay is down.

    `replays`: this id's rows in _control/replays; `versions`: the current versions of
    silver, late, dlq, resolutions; `replayed`: ids in S ∪ L with origin 'replay' and
    this replay_id; `resolved`: event ids of this id's resolutions; `sea_ids`: the run's
    SEA events (all of which must pass under v2)."""
    p: list[str] = []
    phases = sorted(r["phase"] for r in replays)
    if phases != ["started"]:
        return [f"replay {rid} rows {phases}, expected exactly ['started']"]
    if lease_holder != rid:
        p.append(f"writer lease held by {lease_holder!r}, expected {rid}")
    before = cut_of(replays[0])
    if versions["dlq"] != before["dlq"]:
        p.append(f"DLQ version {versions['dlq']} != the before cut's {before['dlq']}")
    if point == "replay_after_start":
        moved = {k: (before[k], versions[k]) for k in ("silver", "late", "resolutions")
                 if versions[k] != before[k]}
        if moved:
            p.append(f"tables moved after the started row: {moved}")
        if replayed or resolved:
            p.append(f"{len(replayed)} replayed rows, {len(resolved)} resolutions already")
        return p
    if replayed != sea_ids:
        p.append(f"S ∪ L hold {len(replayed)} rows of {rid}, want the {len(sea_ids)} SEA "
                 "events")
    want_res = sea_ids if point == "replay_after_resolutions" else set()
    if resolved != want_res:
        p.append(f"{len(resolved)} resolutions of {rid}, want {len(want_res)}")
    if point == "replay_after_data" and versions["resolutions"] != before["resolutions"]:
        p.append("the resolutions table moved before the resolutions step")
    return p


def replay_recovery_problems(point: str, rid: str, fields: Mapping[str, Any] | None,
                             replays: list[dict[str, Any]], s: int,
                             down: Mapping[str, int | None]) -> list[str]:
    """Piece 5 and the exact end state after re-running the same id (plan 4.2).

    `fields`: the re-run's `replay completed` log fields; `down`: the four versions read
    while down; `s`: the run's SEA events."""
    f = fields or {}
    if f.get("msg") != "replay completed":
        return [f"re-run log line {f.get('msg')!r}, expected 'replay completed'"]
    p: list[str] = []
    phases = sorted(r["phase"] for r in replays)
    if phases != ["completed", "started"]:
        p.append(f"replay {rid} rows {phases}, expected one started + one completed")
    if f.get("resumed") is not True:
        p.append(f"resumed {f.get('resumed')!r}, expected True")
    c = f.get("counts") or {}
    ins = (c.get("silver_inserted") or 0) + (c.get("late_inserted") or 0)
    want = {"replay_after_start": (s, 0, s, 0),
            "replay_after_data": (0, s, s, 0),
            "replay_after_resolutions": (0, s, 0, s)}[point]
    got = (ins, c.get("already_present"), c.get("resolutions_inserted"),
           c.get("resolutions_already_present"))
    if got != want:
        p.append(f"(inserted, already_present, resolutions_inserted, "
                 f"resolutions_already_present) = {got}, expected {want}")
    if (c.get("passed"), (c.get("to_silver") or 0) + (c.get("to_late") or 0)) != (s, s):
        p.append(f"passed {c.get('passed')}, to_silver + to_late "
                 f"{(c.get('to_silver') or 0) + (c.get('to_late') or 0)}, expected {s}")
    after = f.get("after") or {}
    before = f.get("before") or {}
    if point == "replay_after_resolutions" and dict(after) != dict(down):
        p.append(f"completed after cut {after} != the versions while down {dict(down)}")
    if point == "replay_after_data":
        want_after = {**down, "resolutions": (down["resolutions"] or 0) + 1}
        if dict(after) != want_after:
            p.append(f"completed after cut {after}, expected {want_after}")
    if point == "replay_after_start":
        want_after = {"silver": before.get("silver", 0) + (1 if c.get("to_silver") else 0),
                      "late": before.get("late", 0) + (1 if c.get("to_late") else 0),
                      "dlq": before.get("dlq"),
                      "resolutions": before.get("resolutions", 0) + 1}
        if dict(after) != want_after:
            p.append(f"completed after cut {after}, expected {want_after}")
    return p


# --- slice 5: gold points ------------------------------------------------------------------

def gold_txn_versions(path: Path, app_id: str = "gold") -> dict[int, int]:
    """{gold run id: the table version whose commit holds txn (app_id, run id)}."""
    from common.delta_log import txn_actions

    if not (path / "_delta_log").is_dir():
        return {}
    out: dict[int, int] = {}
    for t in txn_actions(read_commits(path)):
        if t["appId"] == app_id:
            out[int(t["version"])] = int(t["delta_version"])
    return out


def gold_down_problems(point: str, n: int, runs: list[dict[str, Any]],
                       txn: Mapping[str, Mapping[int, int]],
                       lease_holder: str | None, token: str | None) -> list[str]:
    """F4 piece 4 for a gold point: `started` n without `completed`; the tables hold
    txn n exactly as the point claims; the gold lease is the killed run's."""
    p: list[str] = []
    phases = sorted(r["phase"] for r in runs if r.get("run_id") == n)
    if phases != ["started"]:
        p.append(f"gold run {n} rows {phases}, expected exactly ['started']")
    want_stats = point == "gold_after_tables"
    if n not in txn["match_results"]:
        p.append(f"match_results holds no txn (gold, {n})")
    if (n in txn["champion_patch_stats"]) != want_stats:
        p.append(f"champion_patch_stats {'lacks' if want_stats else 'already holds'} "
                 f"txn (gold, {n})")
    if lease_holder is None or lease_holder != token:
        p.append(f"gold lease held by {lease_holder!r}, expected the killed run's {token!r}")
    return p


def gold_recovery_problems(point: str, n: int, fields: Mapping[str, Any] | None,
                           started_cut: Mapping[str, Any], runs: list[dict[str, Any]],
                           txn_down: Mapping[str, Mapping[int, int]],
                           txn_after: Mapping[str, Mapping[int, int]],
                           versions_down: Mapping[str, int | None],
                           versions_after: Mapping[str, int | None]) -> list[str]:
    """Piece 5 and the exact end state after the re-run of `make gold` (plan 4.3)."""
    f = fields or {}
    p: list[str] = []
    if (f.get("status"), f.get("run_id")) != ("resumed", n):
        return [f"gold re-run status {f.get('status')!r} run {f.get('run_id')}, expected "
                f"'resumed' run {n}"]
    if dict(f.get("cut") or {}) != dict(started_cut):
        p.append(f"resumed at cut {f.get('cut')}, the started row has {dict(started_cut)}")
    phases = sorted(r["phase"] for r in runs if r.get("run_id") == n)
    if phases != ["completed", "started"]:
        p.append(f"gold run {n} rows {phases}, expected one started + one completed")
    mr = txn_down["match_results"].get(n)
    if f.get("match_results_version") != mr or txn_after["match_results"].get(n) != mr:
        p.append(f"match_results txn {n} version {f.get('match_results_version')} / "
                 f"{txn_after['match_results'].get(n)}, the killed attempt wrote {mr}")
    if versions_after["match_results"] != versions_down["match_results"]:
        p.append("match_results got a new version on the re-run (txn skip failed)")
    st_after = txn_after["champion_patch_stats"].get(n)
    if f.get("champion_patch_stats_version") != st_after:
        p.append(f"completed row stats version {f.get('champion_patch_stats_version')} "
                 f"!= the txn {n} version {st_after}")
    if point == "gold_after_tables":
        if st_after != txn_down["champion_patch_stats"].get(n) or \
                versions_after["champion_patch_stats"] != versions_down["champion_patch_stats"]:
            p.append("champion_patch_stats changed on the re-run (txn skip failed)")
    else:
        want = (versions_down["champion_patch_stats"] or 0) + 1
        if st_after != want or versions_after["champion_patch_stats"] != want:
            p.append(f"champion_patch_stats txn {n} at {st_after}, current "
                     f"{versions_after['champion_patch_stats']}; expected exactly one new "
                     f"version {want} written by the re-run")
    return p


def gold_while_down_problems(fields: Mapping[str, Any] | None, exit_code: int | None,
                             want_source: str, want_cut: Mapping[str, Any],
                             beyond: Mapping[str, int | None], match_ids: set[str],
                             present: set[str], absent: set[str]) -> list[str]:
    """`make gold` while the job is down at a silver point (addendum B, live).

    Gold must complete at control row N - 1's cut (`want_source`, `want_cut`), which is
    behind the table that batch N already wrote (`beyond`: {table: its version now});
    `match_ids`: gold match_results after the run; `present`: matches that must be in
    (A's), `absent`: matches that must not (the killed batch's)."""
    f = fields or {}
    if exit_code != 0 or f.get("status") != "completed":
        return [f"gold while down: exit {exit_code}, status {f.get('status')!r}, expected "
                "0 'completed'"]
    p: list[str] = []
    if f.get("cut_source") != want_source:
        p.append(f"gold cut {f.get('cut_source')}, expected {want_source}")
    if dict(f.get("cut") or {}) != dict(want_cut):
        p.append(f"gold cut {f.get('cut')}, expected {dict(want_cut)}")
    for table, now in beyond.items():
        c = (f.get("cut") or {}).get(table)
        if c is None or now is None or not c < now:
            p.append(f"gold cut {table} {c} is not behind the {table} version on disk {now}")
    if present - match_ids:
        p.append(f"{len(present - match_ids)} matches missing from gold: "
                 f"{sorted(present - match_ids)[:5]}")
    if absent & match_ids:
        p.append(f"gold holds matches of the killed batch: {sorted(absent & match_ids)[:5]}")
    return p


# --- slice 6a: the independent VACUUM list, maintenance checks (D3.11) -----------------------

CUT_COLUMNS = ("silver_version", "late_version", "dlq_version", "resolutions_version")


def _data_files(path: Path) -> dict[str, Path]:
    """Non-hidden data files of a table (relative path -> file); not the log."""
    out = {}
    for f in path.rglob("*.parquet"):
        rel = f.relative_to(path)
        if "_delta_log" in rel.parts or any(p.startswith((".", "_")) for p in rel.parts):
            continue
        out[str(rel)] = f
    return out


def vacuum_candidates(path: Path, now: float, retain_hours: int) -> dict[str, Any]:
    """What VACUUM RETAIN `retain_hours` HOURS should delete at time `now`, from the
    Delta log and the directory (independent of Spark):

    * orphans: data files no commit ever listed (`add`), last modified before the cutoff;
    * removed: files a `remove` action removed before the cutoff (its deletionTimestamp)
      that the newest version does not list and that are still on disk.

    Each entry: {path, kind, bytes, mtime, rows (orphans: parquet footer)}; an orphan whose
    footer does not read has rows None and `unreadable` true (it may have held rows). Also
    counts the younger orphans and removed files (not yet eligible). Raises ValueError if
    commit 0 is gone (every add must be known)."""
    commits = read_commits(path)
    if not commits or commits[0][0] != 0:
        raise ValueError(f"{path}: JSON commit 0 is missing; cannot list every add")
    added = {unquote(a["add"]["path"]) for _, acts in commits for a in acts if "add" in a}
    live = {unquote(a["path"]) for a in live_adds(commits)}
    removed_at: dict[str, int] = {}
    for _, acts in commits:
        for a in acts:
            if "remove" in a:
                removed_at[unquote(a["remove"]["path"])] = int(
                    a["remove"].get("deletionTimestamp") or 0)
    cutoff = now - retain_hours * 3600
    files = _data_files(path)
    out: list[dict[str, Any]] = []
    young_orphans = young_removed = 0
    for rel, f in sorted(files.items()):
        st = f.stat()
        if rel not in added:
            if st.st_mtime < cutoff:
                n = _orphan_rows(f)
                out.append({"path": rel, "kind": "orphan", "bytes": st.st_size,
                            "mtime": st.st_mtime, "rows": n, "unreadable": n is None})
            else:
                young_orphans += 1
        elif rel in removed_at and rel not in live:
            if removed_at[rel] / 1000 < cutoff:
                out.append({"path": rel, "kind": "removed", "bytes": st.st_size,
                            "mtime": st.st_mtime, "rows": None,
                            "removed_at": removed_at[rel] / 1000})
            else:
                young_removed += 1
    return {"files": out, "young_orphans": young_orphans, "young_removed": young_removed,
            "live_files": len(live)}


def compare_vacuum_lists(dry: Iterable[str], independent: Mapping[str, Any],
                         live_paths: Iterable[str] = ()) -> list[str]:
    """Problems between Delta's dry-run list and the independent one (empty = they agree):
    any difference, an orphan with rows or unreadable, a listed file in the newest version."""
    d = set(dry)
    ind = {e["path"]: e for e in independent["files"]}
    problems = [f"dry run only: {p}" for p in sorted(d - set(ind))]
    problems += [f"independent list only: {p}" for p in sorted(set(ind) - d)]
    problems += [f"orphan with {e['rows']} rows: {p}" for p, e in sorted(ind.items())
                 if e["kind"] == "orphan" and e["rows"]]
    problems += [f"unreadable orphan (it may have held rows): {p}"
                 for p, e in sorted(ind.items()) if e["kind"] == "orphan" and e.get("unreadable")]
    problems += [f"listed file is in the newest version: {p}"
                 for p in sorted(d & set(live_paths))]
    return problems


def missing_referenced(path: Path) -> list[str]:
    """Files some `add` of some version lists that are not on disk. On an append-only
    table that VACUUM touched only for orphans this must be empty: every version reads."""
    commits = read_commits(path)
    added = {unquote(a["add"]["path"]) for _, acts in commits for a in acts if "add" in a}
    return sorted(p for p in added if not (path / p).exists())


def data_change_commits(path: Path, after: int) -> list[int]:
    """Versions > `after` that change data (an add or remove with dataChange true)."""
    out = []
    for v, acts in read_commits(path):
        if v <= after:
            continue
        for a in acts:
            act = a.get("add") or a.get("remove")
            if act is not None and act.get("dataChange", True):
                out.append(v)
                break
    return out


def operations_after(path: Path, after: int) -> list[tuple[int, str | None]]:
    """(version, commitInfo.operation) of every commit after `after`."""
    return [(v, next((a["commitInfo"].get("operation") for a in acts if "commitInfo" in a),
                     None)) for v, acts in read_commits(path) if v > after]


def last_operation(path: Path, operation: str) -> int | None:
    """The newest version whose commitInfo.operation is `operation`, or None."""
    found = None
    for v, acts in read_commits(path):
        if any(a.get("commitInfo", {}).get("operation") == operation for a in acts):
            found = v
    return found


def cut_rows(path: Path, key_cols: Iterable[str]) -> list[dict[str, Any]]:
    """Rows of an audit table (control, replays, gold runs) with their four cut columns."""
    if not (path / "_delta_log").is_dir():
        return []
    return live_rows(path, [*key_cols, *CUT_COLUMNS])


def cut_tuple(row: Mapping[str, Any]) -> tuple[int, int, int, int] | None:
    if any(row.get(c) is None for c in CUT_COLUMNS):
        return None
    return tuple(int(row[c]) for c in CUT_COLUMNS)  # type: ignore[return-value]


def incomplete(rows: Iterable[Mapping[str, Any]], id_col: str) -> list[Any]:
    """Ids with a `started` row and no `completed` row."""
    phases: dict[Any, set[str]] = {}
    for r in rows:
        phases.setdefault(r[id_col], set()).add(str(r["phase"]))
    return sorted(i for i, ph in phases.items() if "started" in ph and "completed" not in ph)


def newest_completed_cut(rows: Iterable[Mapping[str, Any]], id_col: str
                         ) -> tuple[Any, tuple[int, int, int, int]] | None:
    done = [(cut_tuple(r), r[id_col]) for r in rows if r["phase"] == "completed"]
    done = [(c, i) for c, i in done if c is not None]
    if not done:
        return None
    c, i = max(done, key=lambda x: x[0])
    return i, c
