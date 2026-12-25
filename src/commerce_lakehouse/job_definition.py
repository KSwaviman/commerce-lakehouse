"""Generate a Lakeflow Jobs API request without requiring credentials or SDKs."""

import argparse
import json
import re
from pathlib import Path

GIT_URL = "https://github.com/KSwaviman/commerce-lakehouse.git"

# Keep validation gates separate from write tasks so the job graph makes
# failure propagation and operational evidence visible.
TASKS = (
    ("setup", "00_setup.py"),
    ("bronze_ingestion", "01_bronze_ingestion.py"),
    ("bronze_validation", "01_bronze_validation.py"),
    ("silver_transformation", "02_silver_transformation.py"),
    ("silver_validation", "03_silver_validation.py"),
    ("gold_aggregation", "04_gold_aggregation.py"),
    ("gold_validation", "05_gold_validation.py"),
    ("sql_reporting", "06_sql_reporting.py"),
)


def build_job(git_commit: str, *, catalog: str = "commerce") -> dict:
    """Return a manual, sequential serverless job pinned to a full Git SHA.

    This is deliberately a pure configuration builder, not a deployer.
    Job creation and execution remain explicit authenticated operations.
    """
    if not isinstance(git_commit, str) or not re.fullmatch(r"[0-9a-fA-F]{40}", git_commit):
        raise ValueError("git commit must be a full 40-character hexadecimal SHA")
    if not isinstance(catalog, str) or not re.fullmatch(r"[A-Za-z_][A-Za-z0-9_]*", catalog):
        raise ValueError("invalid catalog identifier")

    tasks = []
    for key, notebook in TASKS:
        params = {"catalog": "{{job.parameters.catalog}}", "repo_root": ""}
        if key == "sql_reporting":
            # Full reports are still reconciled; do not expose personal rows in job output.
            params["show_customer_details"] = "false"
        task = {
            "task_key": key,
            "run_if": "ALL_SUCCESS",
            "timeout_seconds": 1800,
            "max_retries": 0,
            "retry_on_timeout": False,
            "disable_auto_optimization": True,
            "notebook_task": {
                "notebook_path": f"notebooks/{notebook}",
                "source": "GIT",
                "base_parameters": params,
            },
        }
        if tasks:
            task["depends_on"] = [{"task_key": tasks[-1]["task_key"]}]
        tasks.append(task)

    return {
        "name": f"commerce-lakehouse-{catalog}",
        "description": "Validated full-snapshot commerce lakehouse; run serially with all writers.",
        "max_concurrent_runs": 1,
        "queue": {"enabled": False},
        "timeout_seconds": 7200,
        "git_source": {
            "git_url": GIT_URL,
            "git_provider": "gitHub",
            "git_commit": git_commit.lower(),
        },
        "parameters": [{"name": "catalog", "default": catalog}],
        "tasks": tasks,
    }


def main(argv=None):
    """Write one JSON request to a new file; never overwrite an existing one."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--git-commit", required=True, help="Full SHA already pushed to GitHub")
    parser.add_argument("--catalog", default="commerce")
    parser.add_argument("--output", required=True, type=Path)
    args = parser.parse_args(argv)
    job = build_job(args.git_commit, catalog=args.catalog)
    with args.output.open("x", encoding="utf-8", newline="\n") as stream:
        json.dump(job, stream, indent=2)
        stream.write("\n")
    print(f"Rendered {len(job['tasks'])} tasks to {args.output}")


if __name__ == "__main__":
    main()
