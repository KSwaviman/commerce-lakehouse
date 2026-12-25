"""Regression tests for approved snapshot admission before any overwrite."""

import hashlib
import json
from unittest.mock import Mock, patch

import pytest

from commerce_lakehouse import bronze_pipeline as pipeline
from commerce_lakehouse.config import PipelineConfig
from commerce_lakehouse.exceptions import IngestionError
from commerce_lakehouse.schemas import SOURCE_CONTRACTS

pytestmark = pytest.mark.unit
MODULE = "commerce_lakehouse.bronze_pipeline"


@pytest.fixture
def snapshot(tmp_path):
    manifest = {}
    for contract in SOURCE_CONTRACTS:
        body = f"synthetic {contract.filename}".encode()
        (tmp_path / contract.filename).write_bytes(body)
        manifest[contract.filename] = {
            "bytes": len(body), "sha256": hashlib.sha256(body).hexdigest(), "rows": 2,
        }
    manifest_path = tmp_path / "manifest.json"
    manifest_path.write_text(json.dumps(manifest), encoding="utf-8")
    return PipelineConfig(source_root=tmp_path), manifest_path, manifest


@pytest.fixture
def boundary():
    with (
        patch(f"{MODULE}.read_bronze") as reader,
        patch(f"{MODULE}.inspect_bronze", return_value=2) as inspect,
        patch(f"{MODULE}._check_target"),
        patch(f"{MODULE}._publish") as publisher,
        patch(f"{MODULE}._audit_run") as audit,
        patch(f"{MODULE}._audit_file"),
    ):
        publisher.side_effect = lambda _spark, prepared: pipeline.BronzeFileResult(
            prepared.contract.filename, prepared.metadata.source_sha256,
            prepared.target_table, 2, 2,
        )
        yield reader, inspect, publisher, audit


@pytest.mark.parametrize("defect", ["checksum", "size", "missing", "unknown-entry", "bad-rows",
                                    "invalid-json", "invalid-entry", "bad-sha", "bad-size"])
def test_unapproved_snapshot_never_reads_or_publishes(snapshot, boundary, defect):
    config, manifest_path, manifest = snapshot
    reader, _, publisher, audit = boundary
    name = SOURCE_CONTRACTS[-1].filename
    path = config.source_root / name
    if defect == "checksum":
        path.write_bytes(b"x" * manifest[name]["bytes"])
    elif defect == "size":
        path.write_bytes(b"x")
    elif defect == "missing":
        path.unlink()
    elif defect == "unknown-entry":
        manifest["unexpected.json"] = manifest[name]
    elif defect == "bad-rows":
        manifest[name]["rows"] = True
    elif defect == "invalid-entry":
        manifest[name] = None
    elif defect == "bad-sha":
        manifest[name]["sha256"] = "wrong"
    elif defect == "bad-size":
        manifest[name]["bytes"] = -1
    manifest_path.write_text(
        "{" if defect == "invalid-json" else json.dumps(manifest), encoding="utf-8"
    )

    with pytest.raises(IngestionError):
        pipeline.run_bronze(Mock(), config, manifest_path=manifest_path)
    reader.assert_not_called()
    publisher.assert_not_called()
    assert [call.args[3] for call in audit.call_args_list] == ["STARTED", "FAILED"]


def test_approved_snapshot_publishes(snapshot, boundary):
    config, manifest_path, _ = snapshot
    reader, inspect, publisher, _ = boundary
    result = pipeline.run_bronze(Mock(), config, manifest_path=manifest_path)
    assert len(result.files) == reader.call_count == publisher.call_count == 3
    assert all(call.kwargs["expected_rows"] == 2 for call in inspect.call_args_list)


def test_count_disagreement_blocks_all_publication(snapshot, boundary):
    config, manifest_path, _ = snapshot
    _, inspect, publisher, audit = boundary
    inspect.side_effect = [2, 2, IngestionError("unexpected row count")]
    with pytest.raises(IngestionError):
        pipeline.run_bronze(Mock(), config, manifest_path=manifest_path)
    publisher.assert_not_called()
    assert audit.call_args.args[3] == "FAILED"


def test_change_during_preparation_blocks_publication(snapshot, boundary):
    config, manifest_path, _ = snapshot
    reader, _, publisher, audit = boundary

    def change_last_file(*args, **kwargs):
        if reader.call_count == 3:
            (config.source_root / SOURCE_CONTRACTS[0].filename).write_bytes(b"changed")
        return Mock()

    reader.side_effect = change_last_file
    with pytest.raises(IngestionError):
        pipeline.run_bronze(Mock(), config, manifest_path=manifest_path)
    publisher.assert_not_called()
    assert audit.call_args.args[3] == "FAILED"
