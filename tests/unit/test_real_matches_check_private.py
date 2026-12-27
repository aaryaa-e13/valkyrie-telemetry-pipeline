"""Unit tests for research/real_matches/check_private.py. Every id and name here is invented."""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq
import pytest

from research.real_match_data.compare_schema import NAME_FIELD
from research.real_matches import check_private as cp
from tests.unit.test_real_matches_translate import make


@pytest.fixture
def raw(tmp_path: Path) -> Path:
    match, timeline = make(7001)
    for part, content in (("matches", match), ("timelines", timeline)):
        (tmp_path / "raw" / part).mkdir(parents=True)
        (tmp_path / "raw" / part / "XX9_7001.json").write_text(json.dumps(content))
    return tmp_path / "raw"


@pytest.fixture
def lake(tmp_path: Path) -> Path:
    folder = tmp_path / "lake" / "silver"
    folder.mkdir(parents=True)
    pq.write_table(pa.table({"match_id": ["rm_00ff", None], "raw": [b"\x02p_000001", b"\x00"]}),
                   folder / "part-0.parquet")
    (tmp_path / "lake" / "log.json").write_text('{"rows": 2, "msg": "batch"}')
    return tmp_path / "lake"


def run(raw: Path, *folders: Path) -> int:
    return cp.main(["--raw", str(raw), *map(str, folders)])


def test_a_clean_lake(raw: Path, lake: Path, capsys: pytest.CaptureFixture[str]) -> None:
    assert run(raw, lake) == 0
    said = json.loads(capsys.readouterr().out)
    assert said["searched"]["files and parts"] == 2 and said["real values found"] == {}
    assert said["real values"]["puuid"] == 10


@pytest.mark.parametrize("value", ["puuid-7001-0003", "XX9_7001", "Nobody puuid-7001-0003"])
@pytest.mark.parametrize("where", ["a column", "bytes", "a list", "text"])
def test_every_place_is_searched(raw: Path, lake: Path, value: str, where: str,
                                 capsys: pytest.CaptureFixture[str]) -> None:
    cell = {"a column": value, "bytes": b"\x12\xff" + value.encode() + b"\x00",
            "a list": ["x", value]}.get(where)
    if cell is None:
        (lake / "job.log").write_text(f'{{"msg": "batch of {value}"}}')
    else:
        pq.write_table(pa.table({"a": [cell]}), lake / "silver" / "part-1.parquet")
    assert run(raw, lake) == 1
    out = capsys.readouterr()
    assert json.loads(out.out)["real values found"] and value not in out.out + out.err


def test_a_check_that_finds_nothing_says_so(raw: Path, lake: Path, monkeypatch: pytest.MonkeyPatch,
                                            capsys: pytest.CaptureFixture[str]) -> None:
    monkeypatch.setattr(cp, "texts_of", lambda folders: iter([cp.Text("nothing", "nothing")]))
    assert run(raw, lake) == 2
    assert "does not find" in capsys.readouterr().err


def named(raw: Path, name: str) -> None:
    """The first player gets this name."""
    path = raw / "matches" / "XX9_7001.json"
    match = json.loads(path.read_text())
    match["info"]["participants"][0][NAME_FIELD] = name
    path.write_text(json.dumps(match))


@pytest.mark.parametrize("cell, want", [
    ({"n": [777]}, 0), ({"id": ["1234abcd-0777-4777-8777-1234567890ab"]}, 0),
    ({"id": ["p_777"]}, 0), ({"raw": ['{"gold": 777, "who": "x"}']}, 0),
    ({"who": ["777"]}, 1), ({"raw": ['{"gold": 1, "who": "777"}']}, 1), ({"l": [["777"]]}, 1)])
def test_a_number_of_ours_is_not_a_name(raw: Path, lake: Path, cell: dict[str, list[Any]],
                                        want: int, capsys: pytest.CaptureFixture[str]) -> None:
    named(raw, "777")
    pq.write_table(pa.table(cell), lake / "silver" / "part-1.parquet")
    (lake / "job.log").write_text('{"rows": 777}\nplain: 777 rows\n')
    assert run(raw, lake) == want
    said = json.loads(capsys.readouterr().out)
    assert said["searched"]["plain lines"] == 1
    assert said["names that are only a number, not searched for in the plain lines"] == 1
    assert said["real values found"] == ({"player_name": 1} if want else {})


@pytest.mark.parametrize("name", ["Zoé", "Ñandú the Third", "日本語の名前"])
def test_a_name_with_other_letters_is_found_in_json(raw: Path, lake: Path, name: str) -> None:
    """JSON writes such letters as \\u.... ."""
    named(raw, name)
    assert run(raw, lake) == 0
    text = json.dumps({"msg": f"batch of {name}"})
    assert name not in text
    (lake / "job.log").write_text(text)
    assert run(raw, lake) == 1


def test_every_table_of_the_database_is_searched(raw: Path, lake: Path,
                                                 monkeypatch: pytest.MonkeyPatch) -> None:
    asked = []

    def tables(name: str) -> Any:
        asked.append(name)
        yield cp.text_of_rows(["marts", "t", "who"], [("x", 1), ("puuid-7001-0003", 2)])

    monkeypatch.setattr(cp, "tables_of", tables)
    assert run(raw, lake) == 0 and asked == []
    assert cp.main(["--raw", str(raw), "--database", "scratch", str(lake)]) == 1
    assert asked == ["scratch"]


def test_a_missing_folder_is_no_pass(raw: Path, tmp_path: Path) -> None:
    assert run(raw, tmp_path / "gone") == 2
