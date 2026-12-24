"""dbt's own page about the warehouse: every model, column, test and the whole lineage graph.

    make dbt-docs        writes warehouse/dbt/target/dbt-docs.html, about 30 s

Made new each time and never committed: the page that lay in docs/ showed an old state as soon as a
model changed (D6.3). It is built from the fixture lake in a scratch database, so it shows this
checkout's code, and your own warehouse is not touched."""

from __future__ import annotations

import sys
import tempfile
from pathlib import Path

from tests.warehouse.conftest import scratch_database
from tests.warehouse.lakes import lake_at
from tests.warehouse.pipelines import pipeline
from warehouse.dbt_run import PROJECT, run_dbt


def main(target: Path) -> int:
    with tempfile.TemporaryDirectory() as folder, scratch_database() as db:
        tmp = Path(folder)
        built = pipeline(db, lake_at(3, tmp), tmp, "load", "build", seeds=PROJECT / "seeds")
        if built.code != 0:
            print(f"dbt-docs: failed: {built}", file=sys.stderr)
            return 1
        r = run_dbt(["docs", "generate", "--static"], db, load_id=1, output=tmp)
        page = tmp / "target" / "static_index.html"
        if r.returncode != 0 or not page.exists():
            print(f"dbt-docs: failed: {(r.stdout + r.stderr)[-2000:]}", file=sys.stderr)
            return 1
        target.parent.mkdir(parents=True, exist_ok=True)
        target.write_bytes(page.read_bytes())
    print(f"dbt-docs: open {target} in a browser")
    return 0


if __name__ == "__main__":
    sys.exit(main(PROJECT / "target" / "dbt-docs.html"))
