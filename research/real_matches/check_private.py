"""Is a real id or name anywhere in what the pipeline wrote? (slice R.2)

    .venv/bin/python -m research.real_matches.check_private --raw realdata/raw \\
        --database real_matches data/real-matches manifests/real-matches

Reads every file of the given folders and every table of the database. In Parquet files it reads
all rows, old files too, not only the newest version of a table. It searches for every match id,
player id and name of the raw files. Then the check checks itself: real values of every kind are
planted into a Parquet file, a JSON file and a text file of a temporary folder, and the same way
of reading must find all of them. Prints counts only, never a value.

**A number of ours is not a name.** Some players are called something like "777". Counts and offsets
hold every short number, so such a name is searched for only where text can stand: text columns and
the strings inside JSON, not in columns of numbers. In a line that is no JSON the two cannot be told
apart, so it is not searched for there. How many names and lines that concerns is printed.

Exit codes: 0 nothing found and the check works, 1 something found, 2 the check does not work.
"""

from __future__ import annotations

import argparse
import contextlib
import json
import re
import sys
import tempfile
from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass
from pathlib import Path
from typing import Any

import psycopg
import pyarrow as pa
import pyarrow.parquet as pq

from research.real_match_data.compare_schema import (
    PRIVACY_MIN_SUBSTRING,
    collect_identifiers,
    load_raw,
)
from warehouse.config import WarehouseConfig

NAMES = "player_name"
# Our own ids and times: a short number between their dashes is no name.
OURS = re.compile(r"[0-9a-f]{8}(?:-[0-9a-f]{4}){3}-[0-9a-f]{12}|\d{4}-\d\d-\d\d[T ][\d:.+Z-]*")
Ids = Mapping[str, set[str]]


@dataclass
class Text:
    """All of a file or table as one text, and what stands there as text for certain."""

    everything: str
    strings: str
    plain_lines: int = 0            # lines that are no JSON: text or number, nobody can tell


def strings_in(value: Any) -> Iterator[str]:
    """Every string of a value, also inside lists, objects and JSON that is stored as a text."""
    if isinstance(value, bytes):
        yield value.decode("utf-8", "replace")
    elif isinstance(value, dict):
        for k, v in value.items():
            yield str(k)
            yield from strings_in(v)
    elif isinstance(value, list | tuple | set):
        for v in value:
            yield from strings_in(v)
    elif isinstance(value, str):
        inner = None
        if value[:1] in ("{", "["):
            with contextlib.suppress(ValueError):
                inner = json.loads(value)
        if isinstance(inner, dict | list):
            yield from strings_in(inner)
        else:
            yield value


def whole(value: Any) -> str:
    return value.decode("utf-8", "replace") if isinstance(value, bytes) else str(value)


def text_of_rows(names: Sequence[str], columns: Sequence[Sequence[Any]]) -> Text:
    values = [v for column in columns for v in column if v is not None]
    return Text("\n".join([*names, *map(whole, values)]),
                "\n".join([*names, *(s for v in values for s in strings_in(v))]))


def text_of_file(content: str) -> Text:
    """A JSON file, or lines: each is JSON (Delta's log, the job's log) or plain."""
    with contextlib.suppress(ValueError):
        return Text(content, "\n".join(strings_in(json.loads(content))))
    parts: list[str] = []
    plain = 0
    for line in filter(None, map(str.strip, content.splitlines())):
        try:
            parts += strings_in(json.loads(line))
        except ValueError:
            plain += 1
    return Text(content, "\n".join(parts), plain)


def texts_of(folders: Sequence[Path]) -> Iterator[Text]:
    """The content of every file, one after the other. Links are not followed."""
    for path in sorted(p for f in folders for p in ([f] if f.is_file() else f.rglob("*"))):
        if not path.is_file() or path.is_symlink():
            continue
        if path.suffix == ".parquet":
            for batch in pq.ParquetFile(path).iter_batches():
                yield text_of_rows(batch.schema.names, [c.to_pylist() for c in batch.columns])
        else:
            yield text_of_file(path.read_bytes().decode("utf-8", "replace"))


def tables_of(database: str) -> Iterator[Text]:
    """Every table and view of the database that is not Postgres' own."""
    with psycopg.connect(**WarehouseConfig.load().connect_args(database)) as conn:
        found = conn.execute(
            "select table_schema, table_name from information_schema.tables where table_schema "
            "not in ('pg_catalog', 'information_schema') order by 1, 2").fetchall()
        for schema, table in found:
            rows = conn.execute(psycopg.sql.SQL("select * from {}").format(
                psycopg.sql.Identifier(schema, table)))
            names = [d.name for d in rows.description or []]
            yield text_of_rows([schema, table, *names], rows.fetchall())


def numbers_only(ids: Ids) -> set[str]:
    return {v for v in ids.get(NAMES, set()) if v.isdecimal()}


def found_in(text: Text, ids: Ids) -> dict[str, set[str]]:
    """The real values in one text, by kind. A long one is found inside other words too, a short
    one only as a word of its own."""
    # JSON writes é as \u00e9, so its strings are searched as they are after reading.
    both = text.everything + "\n" + text.strings
    short_both, short_strings = (OURS.sub(" ", x) for x in (both, text.strings))
    numbers = numbers_only(ids)
    hits: dict[str, set[str]] = {}
    for kind, values in ids.items():
        for v in values:
            if len(v) < 2:
                continue
            if kind == NAMES and v in numbers:
                found = re.search(rf"(?<!\w){v}(?!\w)", short_strings) is not None
            elif len(v) >= PRIVACY_MIN_SUBSTRING:
                found = v in both
            else:
                found = v in short_both and re.search(
                    rf"(?<!\w){re.escape(v)}(?!\w)", short_both) is not None
            if found:
                hits.setdefault(kind, set()).add(v)
    return hits


def not_caught(ids: Ids) -> list[str]:
    """Kinds of values that are planted and not found, and where. Planted are the shortest and the
    longest of each kind, and one name that is only a number."""
    missed = []
    numbers = numbers_only(ids)
    planted = [(k, sorted((v for v in vs if len(v) >= 2 and (k != NAMES or v not in numbers)),
                          key=lambda v: (len(v), v))) for k, vs in sorted(ids.items())]
    tries = [(k, v, True) for k, vs in planted for v in vs[:1] + vs[-1:]]
    tries += [(NAMES, v, False) for v in sorted(numbers)[:1]]
    for kind, value, in_plain_text in tries:
        for name in ("planted.parquet", "planted.json", "planted.txt"):
            if name == "planted.txt" and not in_plain_text:
                continue
            with tempfile.TemporaryDirectory() as folder:
                path = Path(folder, name)
                if name == "planted.parquet":
                    pq.write_table(pa.table({"a": ["x", value], "n": [1, 2]}), path)
                elif name == "planted.json":
                    path.write_text(json.dumps({"a": {"b": [1, value]}}), encoding="utf-8")
                else:
                    path.write_text(f"job: x {value} y\n", encoding="utf-8")
                if not any(found_in(t, {kind: {value}}) for t in texts_of([Path(folder)])):
                    missed.append(f"{kind} in {name}")
    return missed


def main(argv: Sequence[str] | None = None) -> int:
    p = argparse.ArgumentParser(description="Search what the pipeline wrote for real ids.")
    p.add_argument("--raw", type=Path, required=True, help="folder with matches/ and timelines/")
    p.add_argument("--database", help="search every table of this database too")
    p.add_argument("folders", type=Path, nargs="+")
    args = p.parse_args(argv)
    gone = [f for f in args.folders if not f.exists()]
    ids = collect_identifiers(load_raw(args.raw))
    if gone or not ids:
        print("nothing to search for, or a folder is not there", file=sys.stderr)
        return 2
    missed = not_caught(ids)
    if missed:
        print(f"the check does not find what was planted: {missed}", file=sys.stderr)
        return 2
    hits: dict[str, set[str]] = {}
    counts = {"files and parts": 0, "tables": 0, "characters": 0, "plain lines": 0}
    for kind, texts in (("files and parts", texts_of(args.folders)),
                        ("tables", tables_of(args.database) if args.database else iter(()))):
        for text in texts:
            counts[kind] += 1
            counts["characters"] += len(text.everything)
            counts["plain lines"] += text.plain_lines
            for k, values in found_in(text, ids).items():
                hits.setdefault(k, set()).update(values)
    print(json.dumps({
        "real values": {k: len(v) for k, v in sorted(ids.items())}, "searched": counts,
        "names that are only a number, not searched for in the plain lines": len(
            [v for v in numbers_only(ids) if len(v) >= 2]),
        "planted values found": "all", "real values found": {k: len(v) for k, v in hits.items()}}))
    return 1 if hits else 0


def quiet_main() -> int:
    """The text of an unexpected error could hold a real value: only its kind is shown."""
    try:
        return main()
    except Exception as why:
        print(f"unexpected {type(why).__name__}; nothing more is shown", file=sys.stderr)
        return 2


if __name__ == "__main__":
    sys.exit(quiet_main())
