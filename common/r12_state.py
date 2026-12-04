"""The R12 state file: the last replay whose heavy R12 parts (b, g, h) passed in a verify.

Slice 3 part 2, option b (streaming/oracle_replay.py, "Scope"). Standard library only.

    data/status/r12_verified.json   (in verify's container: /data/status/r12_verified.json)
    {"version": 1, "replay_id": "rp-...", "cut": {"silver": 211, "late": 55, "dlq": 6,
     "resolutions": 3}, "recorded_at": "...Z", "manifest": "manifests/run_X.json",
     "scope": "default"}

Who writes it: the host, never verify (verify mounts ./data read-only). After a verify
whose R12 verdict is PASS in scope "default" or "all", e2e.orchestrator.verify_report
records the report's `state_candidate` (the newest completed replay). `make verify` run
by hand does not write it, so those replays are checked again by the next default verify
(conservative).

Who reads it: verify's default scope, which then runs R12b, g, h only for the replays
newer than the recorded one. A missing, unreadable or foreign file (a replay id or cut
the lake does not have) means "check every replay". The file is a cache of earlier
verify results, not evidence: `verify --all-replays` re-checks everything.
"""

from __future__ import annotations

import json
import os
import tempfile
from collections.abc import Mapping
from datetime import UTC, datetime
from pathlib import Path
from typing import Any

VERSION = 1
CUT_KEYS = ("silver", "late", "dlq", "resolutions")
HOST_PATH = "data/status/r12_verified.json"
CONTAINER_PATH = "/data/status/r12_verified.json"


def read(path: str | Path) -> tuple[dict[str, Any] | None, str | None]:
    """(state, None) or (None, why it is not used). A missing file is not an error."""
    p = Path(path)
    if not p.exists():
        return None, f"no state file at {p}"
    try:
        st = json.loads(p.read_text(encoding="utf-8"))
    except (OSError, ValueError) as exc:
        return None, f"state file {p} unreadable ({exc})"
    cut = st.get("cut") if isinstance(st, dict) else None
    if (not isinstance(st, dict) or st.get("version") != VERSION
            or not isinstance(st.get("replay_id"), str) or not isinstance(cut, dict)
            or any(not isinstance(cut.get(k), int) for k in CUT_KEYS)):
        return None, f"state file {p} is not a version {VERSION} R12 state"
    return st, None


def candidate(report: Mapping[str, Any]) -> dict[str, Any] | None:
    """The state to record from a verify report: its R12 state_candidate, only when the R12
    verdict is PASS and the scope was "default" or "all"; else None."""
    dlq = ((report.get("silver") or {}).get("dlq") or {})
    r12 = dlq.get("r12") or {}
    if (dlq.get("verdicts") or {}).get("R12") != "PASS":
        return None
    if (r12.get("scope") or {}).get("mode") not in ("default", "all"):
        return None
    c = r12.get("state_candidate")
    if not isinstance(c, dict) or not isinstance(c.get("replay_id"), str):
        return None
    return {"replay_id": c["replay_id"], "cut": {k: int(c["cut"][k]) for k in CUT_KEYS},
            "scope": r12["scope"]["mode"]}


def write(path: str | Path, cand: Mapping[str, Any], manifest: str,
          now: datetime | None = None) -> dict[str, Any]:
    """Write the state atomically (temp file + rename) and return it."""
    p = Path(path)
    st = {"version": VERSION, "replay_id": cand["replay_id"], "cut": dict(cand["cut"]),
          "recorded_at": (now or datetime.now(UTC)).strftime("%Y-%m-%dT%H:%M:%SZ"),
          "manifest": manifest, "scope": cand.get("scope")}
    p.parent.mkdir(parents=True, exist_ok=True)
    fd, tmp = tempfile.mkstemp(dir=p.parent, prefix=".r12_state.", suffix=".tmp")
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as f:
            json.dump(st, f, indent=1, sort_keys=True)
            f.write("\n")
        os.replace(tmp, p)
    except BaseException:
        Path(tmp).unlink(missing_ok=True)
        raise
    return st


def record(report: Mapping[str, Any], manifest: str, path: str | Path = HOST_PATH
           ) -> dict[str, Any] | None:
    """Record a verify report's candidate, if any. Returns the state written, or None."""
    cand = candidate(report)
    if cand is None:
        return None
    old, _ = read(path)
    if old is not None and old["replay_id"] == cand["replay_id"] and old["cut"] == cand["cut"]:
        return old                                   # unchanged: keep the first record
    return write(path, cand, manifest)
