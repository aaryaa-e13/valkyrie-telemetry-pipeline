"""Rows of the lake's Parquet files, as the Python values that psycopg writes (D6.1)."""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

UTC_US = pa.timestamp("us", tz="UTC")
BATCH_ROWS = 2000


class UnreadableValue(Exception):
    """A value that has no Python value: the row's first column, the column and the reason."""

    def __init__(self, first: Any, column: str, reason: str) -> None:
        super().__init__(f"{first}: {column}: {reason}")
        self.first, self.column, self.reason = first, column, reason


def as_python(name: str, column: pa.Array, first: pa.Array) -> list[Any]:
    """The column's values. If one has no Python value, the error names its row."""
    try:
        return list(column.to_pylist())
    except (OverflowError, ValueError):                  # UnicodeDecodeError is a ValueError
        for i in range(len(column)):
            try:
                column[i].as_py()
            except (OverflowError, ValueError) as exc:
                reason = ("a time outside of the years 1 to 9999"
                          if pa.types.is_timestamp(column.type) else "text that is not UTF-8")
                row = None if column is first else first[i].as_py()
                raise UnreadableValue(row, name, reason) from exc
        raise


def read_rows(path: Path, columns: Mapping[str, str]) -> Iterator[tuple[Any, ...]]:
    """The file's rows with `columns` (name -> Delta type), in that order.

    A column that the file lacks is NULL, as Delta reads it: files are older than an ALTER
    TABLE ADD COLUMNS. Spark writes times as INT96. pyarrow reads those as nanoseconds, which
    overflow WITHOUT an error after the year 2262, and without a zone. So they are read as
    microseconds, Spark's own precision, and marked as UTC, which is what they are."""
    with pq.ParquetFile(path, coerce_int96_timestamp_unit="us") as f:
        have = [c for c in columns if c in f.schema_arrow.names]
        for batch in f.iter_batches(batch_size=BATCH_ROWS, columns=have):
            nothing = [None] * batch.num_rows
            values = []
            for name, kind in columns.items():
                if name not in have:
                    values.append(nothing)
                    continue
                column = batch.column(name)
                if kind == "timestamp":
                    column = column.cast(UTC_US)
                values.append(as_python(name, column, batch.column(0)))
            yield from zip(*values, strict=True)
