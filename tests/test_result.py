"""Retrieval metadata: a validated, versioned record whose JSON is frozen in a golden file."""

from __future__ import annotations

import dataclasses
import json
from pathlib import Path
from typing import Any

import pytest

from data_platform_access.policy import Policy
from data_platform_access.result import (
    ROLES,
    SCHEMA_VERSION,
    TRANSPORTS,
    RetrievalMetadata,
    Retrieved,
)

GOLDEN = Path(__file__).resolve().parent / "golden" / "retrieval-metadata-v1.json"
CATALOGUE = "10d1596a8204fd2e23b1563e54a696e32eb5b317cfbe95d9d603d1d628ec010f"
PARQUET = "0dd6adae9783bcb3ff7d598d642283f32751c06d5d3b2bedd48574220019b711"
RAW = "944e249cff502e6a4719dfbfc1aec72896b41fb5bc1bb6fdac6da05f4cbadc07"


def _cached_table() -> RetrievalMetadata:
    return RetrievalMetadata(
        dataset_id="example-source.example_table",
        catalog_sha256=CATALOGUE,
        artifact_sha256=PARQUET,
        size_bytes=37,
        policy=Policy.OFFLINE,
        provider_id="local",
        role="canonical",
        transport="cache",
        from_cache=True,
        verified=True,
        least_privilege=None,
    )


def _archived_table() -> RetrievalMetadata:
    return dataclasses.replace(
        _cached_table(),
        policy=Policy.CANONICAL,
        provider_id="example-provider",
        transport="archive",
        from_cache=False,
        least_privilege=True,
    )


def _registry_object() -> RetrievalMetadata:
    return RetrievalMetadata(
        dataset_id=None,
        catalog_sha256=None,
        artifact_sha256=RAW,
        size_bytes=29,
        policy=Policy.CANONICAL,
        provider_id="example-registry",
        role="canonical",
        transport="registry",
        from_cache=False,
        verified=True,
        least_privilege=None,
    )


EXAMPLES = (_cached_table, _archived_table, _registry_object)


def test_the_described_records_match_the_golden_file_byte_for_byte() -> None:
    records = [example().describe() for example in EXAMPLES]
    expected = (json.dumps(records, indent=2) + "\n").encode("utf-8")
    assert GOLDEN.read_bytes() == expected


def test_the_record_is_schema_version_1_with_a_fixed_key_order() -> None:
    record = _cached_table().describe()
    assert SCHEMA_VERSION == 1 and record["schema_version"] == 1
    assert list(record) == [
        "schema_version",
        "dataset_id",
        "catalog_sha256",
        "artifact_sha256",
        "size_bytes",
        "policy",
        "provider_id",
        "role",
        "transport",
        "from_cache",
        "verified",
        "least_privilege",
    ]
    assert json.loads(json.dumps(record)) == record


def test_the_metadata_is_frozen_and_keyword_only() -> None:
    metadata = _cached_table()
    with pytest.raises(dataclasses.FrozenInstanceError):
        metadata.size_bytes = 1  # type: ignore[misc]
    with pytest.raises(TypeError):
        RetrievalMetadata(1, "x.y")  # type: ignore[call-arg]
    assert ROLES == ("canonical", "serving")
    assert TRANSPORTS == ("cache", "archive", "mirror", "registry")


@pytest.mark.parametrize(
    ("changes", "message"),
    [
        ({"schema_version": 2}, "schema version 1 only"),
        ({"dataset_id": ""}, "dataset_id"),
        ({"catalog_sha256": "latest"}, "catalog_sha256 is a full lowercase SHA-256"),
        ({"artifact_sha256": PARQUET[:12]}, "artifact_sha256 is a full lowercase SHA-256"),
        ({"artifact_sha256": PARQUET.upper()}, "artifact_sha256 is a full lowercase SHA-256"),
        ({"size_bytes": -1}, "size_bytes"),
        ({"size_bytes": True}, "size_bytes"),
        ({"policy": "offline"}, "policy is a Policy"),
        ({"provider_id": ""}, "provider_id"),
        ({"provider_id": "Example Provider"}, "provider_id"),
        ({"role": "primary"}, "role is one of canonical, serving"),
        ({"transport": "upstream"}, "transport is one of cache, archive, mirror, registry"),
        ({"from_cache": 1}, "from_cache is a bool"),
        ({"from_cache": False}, "exactly when the transport is the cache"),
        ({"transport": "archive"}, "exactly when the transport is the cache"),
        ({"verified": False}, "only verified retrievals"),
        ({"least_privilege": "yes"}, "least_privilege"),
    ],
)
def test_construction_refuses_an_inconsistent_record(changes: dict[str, Any], message: str) -> None:
    with pytest.raises(ValueError, match=message):
        dataclasses.replace(_cached_table(), **changes)


def test_an_offline_record_always_comes_from_the_cache() -> None:
    with pytest.raises(ValueError, match="offline retrieval always comes from the cache"):
        dataclasses.replace(_archived_table(), policy=Policy.OFFLINE)


def test_retrieved_holds_one_record_or_several() -> None:
    single = Retrieved(Path("table.parquet"), _archived_table())
    assert single.records == (_archived_table(),)
    assert single.describe() == {"metadata": _archived_table().describe()}
    combined = Retrieved({"files": 2}, (_cached_table(), _registry_object()))
    assert combined.records == (_cached_table(), _registry_object())
    assert combined.describe() == {
        "metadata": [_cached_table().describe(), _registry_object().describe()]
    }
    assert json.loads(json.dumps(combined.describe())) == combined.describe()


@pytest.mark.parametrize("metadata", [(), None, _cached_table().describe(), (_cached_table(), 1)])
def test_retrieved_refuses_missing_or_foreign_metadata(metadata: object) -> None:
    with pytest.raises(ValueError, match="metadata is a RetrievalMetadata"):
        Retrieved(None, metadata)  # type: ignore[arg-type]
