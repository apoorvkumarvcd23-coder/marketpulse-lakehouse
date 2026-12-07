"""Build and test local analytics against one read-only published snapshot."""

import argparse
import os
import subprocess
import sys
from pathlib import Path

from marketpulse.batch import current_snapshot

PROJECT = Path(__file__).resolve().parents[1] / "analytics"


def main() -> None:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, required=True, help="batch root with current.json")
    parser.add_argument("--output", type=Path, required=True, help="new directory for dbt output")
    args = parser.parse_args()
    root, output = args.root.resolve(), args.output.resolve()
    if output.is_relative_to(root):
        parser.error("dbt output must be outside the trusted batch root")
    snapshot = current_snapshot(root)
    if snapshot is None:
        parser.error("publish a batch snapshot before running dbt")
    source = snapshot / "warehouse.duckdb"
    if not source.is_file() or not source.resolve().is_relative_to(root):
        parser.error("published snapshot has no local warehouse")
    output.mkdir(parents=True, exist_ok=False)
    environment = {
        **os.environ,
        "DBT_SEND_ANONYMOUS_USAGE_STATS": "false",
        "MARKETPULSE_DBT_SOURCE": source.as_posix(),
        "MARKETPULSE_DBT_OUTPUT": (output / "marketpulse_analytics.duckdb").as_posix(),
    }
    options = [
        "--project-dir",
        str(PROJECT),
        "--profiles-dir",
        str(PROJECT),
        "--target-path",
        str(output / "target"),
        "--log-path",
        str(output / "logs"),
    ]
    for subcommand in (["build"], ["docs", "generate"]):
        subprocess.run(
            [sys.executable, "-c", "from dbt.cli.main import cli; cli()", *subcommand, *options],
            cwd=output,
            env=environment,
            check=True,
        )


if __name__ == "__main__":
    main()
