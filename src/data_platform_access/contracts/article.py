"""Portable article dependency contracts resolved through the exact shared catalogue."""

from __future__ import annotations

import json
import re
from dataclasses import dataclass
from pathlib import Path

from data_platform_lakehouse.archive.catalogue import (
    MAX_MANIFEST,
    DataCatalog,
    DatasetPin,
    ResearchDataError,
    hash_value,
    read_file,
    sha256,
)


@dataclass(frozen=True, slots=True)
class ArticleDependency:
    """A stable local alias for one explicit analytical artifact."""

    name: str
    pin: DatasetPin


@dataclass(frozen=True, slots=True)
class ArticleContract:
    """Immutable article input selection; no database or cloud credentials."""

    article_id: str
    sha256: str
    dependencies: tuple[ArticleDependency, ...]


def read_contract(path: Path) -> ArticleContract:
    """Validate article inputs before any archive or cache access."""
    raw = read_file(path, MAX_MANIFEST)
    document = json.loads(raw)
    if (
        not isinstance(document, dict)
        or set(document) != {"schema_version", "article_id", "datasets"}
        or type(document["schema_version"]) is not int
        or document["schema_version"] != 1
        or not isinstance(document["article_id"], str)
        or not re.fullmatch(r"[a-z0-9]+(?:-[a-z0-9]+)*", document["article_id"])
    ):
        raise ResearchDataError("Invalid article data contract.")
    dependencies = document["datasets"]
    if not isinstance(dependencies, list) or not 1 <= len(dependencies) <= 100:
        raise ResearchDataError("An article contract must pin one to 100 datasets.")
    result: list[ArticleDependency] = []
    aliases: set[str] = set()
    for item in dependencies:
        if (
            not isinstance(item, dict)
            or not {"name", "dataset_id", "catalog_sha256", "parquet_sha256"} <= set(item)
            or not set(item)
            <= {
                "name",
                "dataset_id",
                "catalog_sha256",
                "parquet_sha256",
                "columns",
            }
            or not isinstance(item["name"], str)
            or not re.fullmatch(r"[a-z][a-z0-9_]{0,63}", item["name"])
            or item["name"] in aliases
            or not isinstance(item["dataset_id"], str)
        ):
            raise ResearchDataError("Invalid or duplicated article dependency alias.")
        selected = item.get("columns", [])
        if not isinstance(selected, list) or not all(isinstance(name, str) for name in selected):
            raise ResearchDataError("Invalid selected columns.")
        pin = DatasetPin(
            item["dataset_id"],
            hash_value(item["catalog_sha256"]),
            hash_value(item["parquet_sha256"]),
            tuple(selected),
        )
        pin.validate()
        aliases.add(item["name"])
        result.append(ArticleDependency(item["name"], pin))
    return ArticleContract(document["article_id"], sha256(raw), tuple(result))


def resolve_contract(catalog: DataCatalog, contract: ArticleContract) -> dict[str, object]:
    """Resolve all exact dependencies into local verified Parquet files and provenance."""
    return {
        "article_id": contract.article_id,
        "contract_sha256": contract.sha256,
        "datasets": {
            item.name: catalog.load(item.pin).describe() for item in contract.dependencies
        },
    }
