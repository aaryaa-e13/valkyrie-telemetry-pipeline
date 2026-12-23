"""Rows of the lake's Parquet files, as the Python values that psycopg writes (D6.1)."""

from __future__ import annotations

from collections.abc import Iterator, Mapping
from pathlib import Path
from typing import Any

import pyarrow as pa
import pyarrow.parquet as pq

UTC_US = pa.timestamp("us", tz="UTC")
BATCH_ROWS = 2000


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
                values.append((column.cast(UTC_US) if kind == "timestamp" else column)
                              .to_pylist())
            yield from zip(*values, strict=True)
