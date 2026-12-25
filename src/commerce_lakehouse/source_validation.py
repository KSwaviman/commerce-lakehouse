"""Strict structural checks for the supported full-snapshot file formats.

These checks complement the Spark readers: CSV readers can pad/truncate fields,
and a fixed JSON schema alone cannot distinguish missing fields from null values.
No business transformation is performed here.
"""

import csv
import hashlib
import json
import re
from collections import Counter
from dataclasses import dataclass
from pathlib import Path

from commerce_lakehouse.exceptions import (
    EmptySourceError,
    SourceFileError,
    SourceParseError,
    SourceSchemaError,
)
from commerce_lakehouse.schemas import SOURCE_CONTRACTS, SourceContract

# A multi-line JSON array is an indivisible input file. Bound the driver's
# structural validation memory for this snapshot-oriented ingestion adapter.
MAX_JSON_BYTES = 64 * 1024 * 1024
_HASH_CHUNK_BYTES = 1024 * 1024


@dataclass(frozen=True, slots=True)
class SourceLayout:
    """Observed field order and number of physical data records."""

    columns: tuple[str, ...]
    row_count: int


def validate_columns(columns: tuple[str, ...], contract: SourceContract) -> None:
    """Reject schema drift before Spark can drop or invent columns."""
    duplicates = sum(count - 1 for count in Counter(columns).values() if count > 1)
    missing = sorted(set(contract.source_columns) - set(columns))
    unexpected = len(set(columns) - set(contract.source_columns))
    if duplicates or missing or unexpected:
        raise SourceSchemaError(
            f"{contract.filename}: invalid columns; missing={missing}, "
            f"unexpected_count={unexpected}, duplicate_count={duplicates}"
        )


def file_sha256(path: Path) -> str:
    """Hash every original byte using a bounded streaming buffer."""
    digest = hashlib.sha256()
    try:
        with path.open("rb") as stream:
            for chunk in iter(lambda: stream.read(_HASH_CHUNK_BYTES), b""):
                digest.update(chunk)
    except OSError as exc:
        raise SourceFileError(
            f"Cannot access source file {path.name} ({type(exc).__name__})"
        ) from None
    return digest.hexdigest()


def validate_csv(path: Path, contract: SourceContract) -> SourceLayout:
    """Validate header and widths with an RFC-style, streaming CSV reader."""
    try:
        with path.open("r", encoding="utf-8-sig", newline="") as stream:
            reader = csv.reader(stream, strict=True)
            header = next(reader, None)
            if not header:
                raise EmptySourceError(f"{contract.filename}: missing CSV header")
            columns = tuple(header)
            validate_columns(columns, contract)

            row_count = 0
            for index, row in enumerate(reader, start=1):
                if len(row) != len(columns):
                    raise SourceSchemaError(
                        f"{contract.filename}: record {index} has {len(row)} "
                        f"fields; expected {len(columns)}"
                    )
                row_count += 1
    except (UnicodeError, csv.Error) as exc:
        raise SourceParseError(
            f"{contract.filename}: malformed UTF-8 CSV ({type(exc).__name__})"
        ) from None
    except OSError as exc:
        raise SourceFileError(f"Cannot read {contract.filename}") from exc

    if row_count == 0:
        raise EmptySourceError(f"{contract.filename}: CSV contains no data rows")
    return SourceLayout(columns, row_count)


def _unique_object(pairs: list[tuple[str, object]]) -> dict[str, object]:
    """JSON's default last-key-wins behavior would hide duplicate fields."""
    result: dict[str, object] = {}
    for key, value in pairs:
        if key in result:
            raise SourceSchemaError("JSON object contains a duplicate field")
        result[key] = value
    return result


def _reject_nonfinite(token: str) -> None:
    """Reject nonstandard JSON numeric constants such as NaN and Infinity."""
    raise SourceParseError("JSON contains a non-finite numeric constant")


def validate_json(path: Path, contract: SourceContract) -> SourceLayout:
    """Validate the bounded, UTF-8 top-level array and every record's keys."""
    try:
        with path.open("rb") as stream:
            payload = stream.read(MAX_JSON_BYTES + 1)
    except OSError as exc:
        raise SourceFileError(f"Cannot read {contract.filename}") from exc

    if len(payload) > MAX_JSON_BYTES:
        raise SourceParseError(
            f"{contract.filename}: JSON exceeds the {MAX_JSON_BYTES} byte "
            "snapshot validation limit"
        )
    if not payload.strip():
        raise EmptySourceError(f"{contract.filename}: empty JSON file")

    try:
        # Numeric lexemes are strings for validation: no floating point
        # conversion is needed. The Spark reader performs actual ingestion.
        records = json.loads(
            payload.decode("utf-8-sig"),
            object_pairs_hook=_unique_object,
            parse_int=str,
            parse_float=str,
            parse_constant=_reject_nonfinite,
        )
    except (UnicodeError, json.JSONDecodeError, RecursionError) as exc:
        raise SourceParseError(
            f"{contract.filename}: malformed UTF-8 JSON ({type(exc).__name__})"
        ) from None

    if not isinstance(records, list):
        raise SourceParseError(f"{contract.filename}: expected a top-level JSON array")
    if not records:
        raise EmptySourceError(f"{contract.filename}: JSON array contains no records")

    for index, record in enumerate(records, start=1):
        if not isinstance(record, dict):
            raise SourceParseError(f"{contract.filename}: record {index} is not an object")
        validate_columns(tuple(record), contract)
        if any(value is not None and not isinstance(value, str) for value in record.values()):
            raise SourceSchemaError(
                f"{contract.filename}: record {index} contains a non-string/non-number scalar "
                "or nested value"
            )

    return SourceLayout(contract.source_columns, len(records))


def verify_snapshot_manifest(manifest_path: Path, source_root: Path) -> dict:
    """Verify the exact approved snapshot before any business-table writes.

    The manifest is trusted, version-controlled configuration. Files must
    remain immutable for the entire run; a hash check is not a file lock.
    Only the contracted input paths are consumed.
    """
    try:
        manifest = json.loads(
            manifest_path.read_text(encoding="utf-8"), object_pairs_hook=_unique_object
        )
    except (OSError, UnicodeError, ValueError) as exc:
        raise SourceFileError("Cannot read approved source manifest") from exc

    if not isinstance(manifest, dict) or set(manifest) != {
        contract.filename for contract in SOURCE_CONTRACTS
    }:
        raise SourceSchemaError("Approved manifest must identify exactly the contracted files")

    for name, entry in manifest.items():
        if (
            not isinstance(entry, dict)
            or type(entry.get("bytes")) is not int
            or entry["bytes"] <= 0
            or type(entry.get("rows")) is not int
            or entry["rows"] <= 0
            or not isinstance(entry.get("sha256"), str)
            or not re.fullmatch(r"[0-9a-f]{64}", entry["sha256"])
        ):
            raise SourceSchemaError(f"{name}: invalid approved manifest entry")
        path = source_root / name
        try:
            size = path.stat().st_size
        except OSError as exc:
            raise SourceFileError(f"{name}: approved input unavailable") from exc
        if size != entry["bytes"] or file_sha256(path) != entry["sha256"]:
            raise SourceFileError(f"{name}: approved snapshot size/checksum mismatch")
    return manifest
