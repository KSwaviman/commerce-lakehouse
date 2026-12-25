"""Executable contract for a serialized, Git-pinned Lakeflow job."""

import json
from pathlib import Path

import pytest

from commerce_lakehouse.job_definition import build_job, main

pytestmark = pytest.mark.unit
SHA = "0123456789abcdef0123456789abcdef01234567"
EXPECTED = [
    ("setup", "00_setup.py"),
    ("bronze_ingestion", "01_bronze_ingestion.py"),
    ("bronze_validation", "01_bronze_validation.py"),
    ("silver_transformation", "02_silver_transformation.py"),
    ("silver_validation", "03_silver_validation.py"),
    ("gold_aggregation", "04_gold_aggregation.py"),
    ("gold_validation", "05_gold_validation.py"),
    ("sql_reporting", "06_sql_reporting.py"),
]


def test_exact_task_order_and_existing_notebook_paths():
    job = build_job(SHA)
    assert [task["task_key"] for task in job["tasks"]] == [key for key, _ in EXPECTED]
    root = Path(__file__).resolve().parents[2]
    for task, (_, file) in zip(job["tasks"], EXPECTED, strict=True):
        path = task["notebook_task"]["notebook_path"]
        assert path == f"notebooks/{file}"
        assert (root / path).is_file()
        assert task["notebook_task"]["source"] == "GIT"


def test_all_tasks_wait_for_previous_success():
    tasks = build_job(SHA)["tasks"]
    for index, task in enumerate(tasks):
        depends = [] if index == 0 else [{"task_key": EXPECTED[index - 1][0]}]
        assert task.get("depends_on", []) == depends
        assert task["run_if"] == "ALL_SUCCESS"


def test_immutable_git_source():
    source = build_job(SHA)["git_source"]
    assert source == {
        "git_url": "https://github.com/KSwaviman/commerce-lakehouse.git",
        "git_provider": "gitHub", "git_commit": SHA,
    }


def test_serialized_manual_job_no_classic_compute():
    job = build_job(SHA)
    assert job["max_concurrent_runs"] == 1
    assert job["queue"] == {"enabled": False}
    assert job["timeout_seconds"] == 7200
    assert not {"schedule", "trigger", "continuous", "job_clusters"} & job.keys()
    for task in job["tasks"]:
        assert not {"new_cluster", "existing_cluster_id", "job_cluster_key"} & task.keys()
        assert task["timeout_seconds"] == 1800


def test_no_automatic_publication_retries():
    for task in build_job(SHA)["tasks"]:
        assert task["max_retries"] == 0
        assert task["retry_on_timeout"] is False
        assert task["disable_auto_optimization"] is True


def test_parameters_and_private_reporting_default():
    job = build_job(SHA, catalog="commerce_dev")
    assert job["name"] == "commerce-lakehouse-commerce_dev"
    assert job["parameters"] == [{"name": "catalog", "default": "commerce_dev"}]
    for task in job["tasks"]:
        params = task["notebook_task"]["base_parameters"]
        assert params["catalog"] == "{{job.parameters.catalog}}"
        assert params["repo_root"] == ""
        if task["task_key"] == "sql_reporting":
            assert params["show_customer_details"] == "false"
        else:
            assert "show_customer_details" not in params


@pytest.mark.parametrize("sha", ["main", "abc123", "", "g" * 40, "a" * 41, None])
def test_unpinned_or_invalid_reference_rejected(sha):
    with pytest.raises(ValueError, match="commit"):
        build_job(sha)


@pytest.mark.parametrize("catalog", ["", "a.b", "a-b", "1bad", "a; DROP TABLE x"])
def test_invalid_catalog_rejected(catalog):
    with pytest.raises(ValueError, match="catalog"):
        build_job(SHA, catalog=catalog)


def test_cli_creates_valid_json_without_overwriting(tmp_path):
    target = tmp_path / "job.json"
    main(["--git-commit", SHA, "--output", str(target)])
    assert json.loads(target.read_text(encoding="utf-8")) == build_job(SHA)
    with pytest.raises(FileExistsError):
        main(["--git-commit", SHA, "--output", str(target)])
