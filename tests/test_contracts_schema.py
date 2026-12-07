"""The article-data-v1 JSON schema: shipped with the package, the lab's, and true to the code.

The schema documents the contract for other tools; :func:`read_contract` checks documents in
code, as the lab's does, and never loads the schema. ``jsonschema`` is a development dependency
only, used here to validate the example and to compare the two checks.
"""

from __future__ import annotations

import copy
import hashlib
import json
from collections.abc import Iterator
from importlib.resources import files
from pathlib import Path
from typing import Any

import pytest
from data_platform_lakehouse.archive.catalogue import ResearchDataError
from jsonschema import Draft202012Validator
from support.network_guard import NetworkGuard, network_guard

import data_platform_access.contracts
from data_platform_access.contracts.article import read_contract

REPOSITORY = Path(__file__).resolve().parents[1]
SCHEMA = files(data_platform_access.contracts) / "schemas" / "article-data-v1.schema.json"
EXAMPLE = REPOSITORY / "docs" / "examples" / "article-data.example.json"
LAB_SHA256 = {
    "schema": "2b8af9c21f7aa59ce9b4c4b29a64d6c1081d46c95ff69a09a108216e7451d80e",
    "example": "18aa68281e6d874cf6505b9e8967a85d87caa80efac7404c4614e51545a43468",
}
"""SHA-256 of ``schemas/article-data-v1.schema.json`` and
``docs/examples/article-data.example.json`` at the lab's source commit (LF line endings)."""


@pytest.fixture(autouse=True)
def _offline() -> Iterator[NetworkGuard]:
    """Every test here runs with every socket connection blocked."""
    with network_guard() as guard:
        yield guard


def _schema() -> dict[str, Any]:
    document: dict[str, Any] = json.loads(SCHEMA.read_text(encoding="utf-8"))
    return document


def _example() -> dict[str, Any]:
    document: dict[str, Any] = json.loads(EXAMPLE.read_text(encoding="utf-8"))
    return document


def _lf(payload: bytes) -> bytes:
    """The bytes with a Windows checkout's CRLF line endings back to the repository's LF."""
    return payload.replace(b"\r\n", b"\n")


def test_the_schema_is_package_data() -> None:
    assert SCHEMA.is_file()
    assert _schema()["title"] == "Research article data contract v1"


def test_the_schema_and_the_example_are_the_lab_s() -> None:
    assert hashlib.sha256(_lf(SCHEMA.read_bytes())).hexdigest() == LAB_SHA256["schema"]
    assert hashlib.sha256(_lf(EXAMPLE.read_bytes())).hexdigest() == LAB_SHA256["example"]


def test_the_schema_is_a_valid_draft_2020_12_schema() -> None:
    schema = _schema()
    assert schema["$schema"] == "https://json-schema.org/draft/2020-12/schema"
    Draft202012Validator.check_schema(schema)


def test_the_example_is_valid_against_the_schema() -> None:
    validator = Draft202012Validator(_schema())
    assert [error.message for error in validator.iter_errors(_example())] == []


def _variant(change: str) -> dict[str, Any]:
    """The example with one change applied; the dependency keeps a v1 model's columns."""
    document = copy.deepcopy(_example())
    item = document["datasets"][0]
    if change == "a generic table":
        item.update(dataset_id="example.observations", columns=["year"])
    elif change == "no columns":
        del item["columns"]
    elif change == "an empty column list":
        item["columns"] = []
    elif change == "100 dependencies":
        document["datasets"] = [dict(item, name=f"gdp_{index}") for index in range(100)]
    elif change == "no article ID":
        del document["article_id"]
    elif change == "another key":
        document["title"] = "Example"
    elif change == "schema version 2":
        document["schema_version"] = 2
    elif change == "schema version true":
        document["schema_version"] = True
    elif change == "schema version as text":
        document["schema_version"] = "1"
    elif change == "an uppercase article ID":
        document["article_id"] = "Housing"
    elif change == "a doubled hyphen":
        document["article_id"] = "housing--affordability"
    elif change == "no dependency":
        document["datasets"] = []
    elif change == "101 dependencies":
        document["datasets"] = [dict(item, name=f"gdp_{index}") for index in range(101)]
    elif change == "another dependency key":
        item["path"] = "gdp.parquet"
    elif change == "no catalogue pin":
        del item["catalog_sha256"]
    elif change == "an uppercase alias":
        item["name"] = "GDP"
    elif change == "a 65-character alias":
        item["name"] = "g" * 65
    elif change == "a dataset ID without a table":
        item["dataset_id"] = "gdp-resilience"
    elif change == "a catalogue named latest":
        item["catalog_sha256"] = "latest"
    elif change == "an uppercase Parquet pin":
        item["parquet_sha256"] = "A" * 64
    elif change == "a duplicate column":
        item["columns"] = ["year", "year"]
    elif change == "a column name with a space":
        item["columns"] = ["country iso3"]
    elif change == "a numeric column":
        item["columns"] = [1]
    elif change == "schema version 1.0":
        document["schema_version"] = 1.0
    elif change == "a duplicate alias":
        document["datasets"] = [item, dict(item)]
    elif change == "a column outside the model":
        item["columns"] = ["missing"]
    elif change == "an unknown v1 table":
        item["dataset_id"] = "gdp-resilience.unknown"
    else:
        raise AssertionError(change)
    return document


AGREED = {
    "a generic table": True,
    "no columns": True,
    "an empty column list": True,
    "100 dependencies": True,
    "no article ID": False,
    "another key": False,
    "schema version 2": False,
    "schema version true": False,
    "schema version as text": False,
    "an uppercase article ID": False,
    "a doubled hyphen": False,
    "no dependency": False,
    "101 dependencies": False,
    "another dependency key": False,
    "no catalogue pin": False,
    "an uppercase alias": False,
    "a 65-character alias": False,
    "a dataset ID without a table": False,
    "a catalogue named latest": False,
    "an uppercase Parquet pin": False,
    "a duplicate column": False,
    "a column name with a space": False,
    "a numeric column": False,
}
"""Changes to the example, and whether the schema and the code both accept the result."""
CODE_ONLY = (
    "schema version 1.0",
    "a duplicate alias",
    "a column outside the model",
    "an unknown v1 table",
)
"""Changes the schema accepts and the code refuses: JSON Schema compares 1.0 equal to 1, cannot
require unique aliases, and does not know the registered model definitions."""


def _code_accepts(tmp_path: Path, document: dict[str, Any]) -> bool:
    path = tmp_path / "article-data.json"
    path.write_text(json.dumps(document), encoding="utf-8")
    try:
        read_contract(path)
    except ResearchDataError:
        return False
    return True


@pytest.mark.parametrize(("change", "accepted"), sorted(AGREED.items()))
def test_the_schema_and_the_code_agree(tmp_path: Path, change: str, accepted: bool) -> None:
    document = _variant(change)
    assert Draft202012Validator(_schema()).is_valid(document) is accepted
    assert _code_accepts(tmp_path, document) is accepted


@pytest.mark.parametrize("change", CODE_ONLY)
def test_the_code_is_stricter_than_the_schema(tmp_path: Path, change: str) -> None:
    document = _variant(change)
    assert Draft202012Validator(_schema()).is_valid(document)
    assert not _code_accepts(tmp_path, document)
