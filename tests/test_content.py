"""Content hashes: agreement with connectors' publication hash, and the verification of rows.

The hash is data-platform-core's ``canonical_sha256``. These tests prove that access computes
exactly what connectors' publication plans compute, through connectors' own code (MySQL,
document, MotherDuck and BigQuery plans, built without a connection) and through the lakehouse's own
``archive.source.source_from_catalog`` over a published archive, and that :func:`verify_rows`
refuses every way rows can differ, naming the location by its label and never a host or a value.
Every test runs inside the network guard with nothing allowed.
"""

from __future__ import annotations

import datetime
import math
from collections.abc import Callable, Iterator
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from data_platform_connectors.analytical.motherduck.publication import TablePlan
from data_platform_connectors.document.publication import DocumentPlan
from data_platform_connectors.google.publication import TablePlan as BigQueryPlan
from data_platform_connectors.google.settings import BigQuerySettings, GcpProject
from data_platform_connectors.relational.mysql.publication import PublicationPlan
from data_platform_core.tables import PublicationError, SourceTable, canonical_sha256
from data_platform_lakehouse.archive.catalogue import TableEntry, parse_manifest
from data_platform_lakehouse.archive.source import source_from_catalog
from support.curated_archive import DATASETS, Published, build_archive
from support.network_guard import NetworkGuard, network_guard
from support.placed_archive import P1, P2, artifact_key, location, placed, rows_location

from data_platform_access.content import (
    ContentError,
    ExpectedContent,
    content_sha256_of,
    content_sha256_of_parquet,
    parquet_rows,
    verify_rows,
)
from data_platform_access.errors import VerificationFailed
from data_platform_access.placements import Placement, TablePlacement
from data_platform_access.policy import Policy
from data_platform_access.serving import ARROW_TYPES

COLUMNS = (
    ("key", "VARCHAR"),
    ("year", "BIGINT"),
    ("value", "DOUBLE"),
    ("flag", "BOOLEAN"),
    ("day", "DATE"),
    ("small", "INTEGER"),
)
ROWS = (
    ("north", 2020, 1.5, True, datetime.date(2020, 1, 31), 1),
    ("south", 2021, None, False, datetime.date(2021, 2, 28), None),
    ("east", -3, 0.1, None, None, -7),
    ("ouest-é", 2023, 1e-300, True, datetime.date(1999, 12, 31), 2**31 - 1),
)
"""A synthetic table: every declared type, NULLs, a negative, a tiny float and non-ASCII text."""
LABEL = f"location {P2} (serving, example-sql/table)"
SECRET_VALUE = "https://user:secret@example.invalid/bucket?token=abc"
"""A value shaped like a URL with a credential: never shown by an error."""


@pytest.fixture(autouse=True)
def _offline() -> Iterator[NetworkGuard]:
    with network_guard() as guard:
        yield guard
    assert guard.blocked == []


def _source(rows: tuple[tuple[object, ...], ...] = ROWS) -> SourceTable:
    return SourceTable(
        dataset_id="example.mixed",
        name="mixed",
        columns=COLUMNS,
        keys=("key",),
        catalog_sha256="a" * 64,
        parquet_sha256="b" * 64,
        rows=rows,
    )


def _parquet(path: Path, rows: tuple[tuple[object, ...], ...] = ROWS) -> Path:
    arrays = [
        pa.array([row[index] for row in rows], type=ARROW_TYPES[kind])
        for index, (_, kind) in enumerate(COLUMNS)
    ]
    pq.write_table(pa.Table.from_arrays(arrays, names=[name for name, _ in COLUMNS]), path)
    return path


# Agreement with connectors and the lakehouse ---------------------------------------------------


def test_the_hash_is_connectors_publication_hash_through_connectors_own_code(
    tmp_path: Path,
) -> None:
    source = _source()
    expected = content_sha256_of(source)
    assert expected == canonical_sha256(source.column_names, source.rows)
    # Each plan is built by connectors' own code, without a connection.
    assert PublicationPlan.build(source).content_sha256 == expected
    assert DocumentPlan.build(source).content_sha256 == expected
    assert TablePlan.build(source, "example_db", "example_schema").content_sha256 == expected
    project = GcpProject("example-project", "0", "example", allow_billing=False)
    settings = BigQuerySettings(project, "example_dataset", "example-location", "sandbox", 1)
    assert BigQueryPlan.build(source, settings).content_sha256 == expected
    # The same table as Parquet, read as connectors' read_parquet_rows reads it.
    path = _parquet(tmp_path / "mixed.parquet")
    declared = content_sha256_of_parquet(path, columns=COLUMNS, rows=len(ROWS))
    assert declared == expected
    assert content_sha256_of_parquet(path) == expected  # the file's own order and count
    assert content_sha256_of_parquet(str(path), columns=[name for name, _ in COLUMNS]) == expected
    assert content_sha256_of_parquet(path.read_bytes(), columns=COLUMNS, rows=4) == expected
    # Independent of row order, as the publication gates are.
    assert content_sha256_of(_source(tuple(reversed(ROWS)))) == expected
    assert (
        content_sha256_of_parquet(_parquet(tmp_path / "reversed.parquet", ROWS[::-1])) == expected
    )


def test_one_changed_value_changes_the_hash() -> None:
    changed = ((*ROWS[0][:2], 1.25, *ROWS[0][3:]), *ROWS[1:])
    assert content_sha256_of(_source(changed)) != content_sha256_of(_source())
    with pytest.raises(TypeError):
        content_sha256_of(ROWS)  # type: ignore[arg-type]


@pytest.fixture(scope="module")
def published(tmp_path_factory: pytest.TempPathFactory) -> Published:
    root = tmp_path_factory.mktemp("content")
    return build_archive(root / "work", root / "archive")


def _entries(published: Published) -> dict[str, TableEntry]:
    raw = (published.archive / f"catalog/v2/{published.catalog_sha256}.json").read_bytes()
    entries = parse_manifest(raw, published.catalog_sha256)
    return {entry.definition.dataset_id: entry for entry in entries}


@pytest.mark.parametrize("dataset", DATASETS)
def test_the_hash_of_a_canonical_parquet_is_the_lakehouse_source_s_publication_hash(
    published: Published, dataset: str
) -> None:
    entry = _entries(published)[dataset]
    # The lakehouse resolves the pins through its verified archive, as a publisher does.
    source, size = source_from_catalog(
        dataset,
        published.catalog_sha256,
        published.parquet(dataset),
        backend="cache",
        cache_root=published.archive,
    )
    assert size == entry.size_bytes
    path = published.archive / artifact_key(published.parquet(dataset))
    found = content_sha256_of_parquet(path, columns=entry.definition.columns, rows=entry.rows)
    assert found == content_sha256_of(source) == PublicationPlan.build(source).content_sha256
    assert found == content_sha256_of_parquet(path)
    names, rows = parquet_rows(path.read_bytes(), columns=entry.definition.columns, rows=entry.rows)
    assert names == source.column_names and rows == source.rows


# Refusals of the Parquet reader ----------------------------------------------------------------


def test_a_parquet_file_that_is_not_the_declared_table_is_refused(tmp_path: Path) -> None:
    path = _parquet(tmp_path / "mixed.parquet")
    reordered = (COLUMNS[1], COLUMNS[0], *COLUMNS[2:])
    for columns, rows, message in (
        (reordered, 4, "not the declared table"),
        (COLUMNS[:-1], 4, "not the declared table"),
        (COLUMNS, 5, "not the declared table"),
    ):
        with pytest.raises(ContentError, match=message) as raised:
            content_sha256_of_parquet(path, columns=columns, rows=rows)
        assert isinstance(raised.value.__cause__, PublicationError)
    with pytest.raises(ContentError, match="not a Parquet file"):
        content_sha256_of_parquet(b"not parquet")
    with pytest.raises(ContentError, match="not a Parquet file"):
        content_sha256_of_parquet(path.read_bytes()[:-20], columns=COLUMNS, rows=4)
    with pytest.raises(FileNotFoundError):
        content_sha256_of_parquet(tmp_path / "missing.parquet")


def test_a_non_finite_number_is_refused(tmp_path: Path) -> None:
    rows = ((*ROWS[0][:2], math.inf, *ROWS[0][3:]), *ROWS[1:])
    path = _parquet(tmp_path / "inf.parquet", rows)
    with pytest.raises(ContentError, match="non-finite"):
        content_sha256_of_parquet(path, columns=COLUMNS, rows=4)


def test_the_reader_s_arguments_are_checked() -> None:
    calls: list[Callable[[], object]] = [
        lambda: parquet_rows(1),  # type: ignore[arg-type]
        lambda: parquet_rows(b"", columns="key"),
        lambda: parquet_rows(b"", columns=[""]),
        lambda: parquet_rows(b"", rows=-1),
        lambda: parquet_rows(b"", rows=True),
    ]
    for call in calls:
        with pytest.raises(TypeError):
            call()


# verify_rows ---------------------------------------------------------------------------------


def _expected(**changes: object) -> ExpectedContent:
    values: dict[str, object] = {
        "label": LABEL,
        "columns": tuple(name for name, _ in COLUMNS),
        "content_sha256": content_sha256_of(_source()),
        "rows": len(ROWS),
        "policy": Policy.PREFERRED,
        "locations": ("cache /example/curated", LABEL),
    }
    values.update(changes)
    return ExpectedContent(**values)  # type: ignore[arg-type]


NAMES = [name for name, _ in COLUMNS]


def _refused(names: object, values: object, message: str, **changes: object) -> VerificationFailed:
    with pytest.raises(VerificationFailed, match=message) as raised:
        verify_rows(names, values, _expected(**changes))  # type: ignore[arg-type]
    error = raised.value
    assert error.policy == "preferred" and error.locations == ("cache /example/curated", LABEL)
    assert LABEL in str(error) and "Nothing read from it is returned" in str(error)
    for secret in (SECRET_VALUE, "example.invalid", "secret", "token=abc"):
        assert secret not in str(error)
    return error


def test_matching_rows_verify_in_any_order_and_any_sequence_type() -> None:
    verify_rows(NAMES, ROWS, _expected())
    verify_rows(tuple(NAMES), [list(row) for row in reversed(ROWS)], _expected())
    verify_rows(NAMES, ROWS, _expected(rows=None))


def test_one_changed_value_is_refused_without_showing_it() -> None:
    changed = (("north", 2020, 1.5, True, datetime.date(2020, 1, 31), 2), *ROWS[1:])
    error = _refused(NAMES, changed, "canonical content hash is [0-9a-f]{64}, not the table's")
    assert content_sha256_of(_source()) in str(error)
    secret = ((SECRET_VALUE, *ROWS[0][1:]), *ROWS[1:])
    _refused(NAMES, secret, "content hash")


@pytest.mark.parametrize(
    ("names", "message"),
    [
        (NAMES[:-1], "has 5 column\\(s\\) where the table declares 6.*small\\) is missing"),
        ([NAMES[1], NAMES[0], *NAMES[2:]], "column 1 is not the declared key, which is elsewhere"),
        ([*NAMES, "extra"], "1 column\\(s\\) follow the declared ones"),
        (["Key", *NAMES[1:]], "column 1 is not the declared key, which is missing"),
        ([SECRET_VALUE, *NAMES[1:]], "column 1 is not the declared key"),
        ("key", "not a sequence of names"),
        ([1, *NAMES[1:]], "not a sequence of names"),
    ],
    ids=["missing", "reordered", "extra", "renamed", "a value as a name", "a string", "a number"],
)
def test_columns_other_than_the_declared_ones_are_refused(names: object, message: str) -> None:
    rows = [row[: len(names)] if isinstance(names, list) else row for row in ROWS]
    _refused(names, rows, message)


def test_an_extra_or_missing_row_is_refused() -> None:
    _refused(NAMES, (*ROWS, ROWS[0]), "5 row\\(s\\) where the table declares 4")
    _refused(NAMES, ROWS[:-1], "3 row\\(s\\) where the table declares 4")
    # Without a declared count, the hash refuses them.
    _refused(NAMES, (*ROWS, ROWS[0]), "content hash", rows=None)


def test_rows_that_are_not_rows_are_refused() -> None:
    _refused(NAMES, "rows", "not a sequence of rows")
    _refused(NAMES, (ROWS[0][:-1], *ROWS[1:]), "row 1 does not hold one value per")
    _refused(NAMES, (*ROWS[:-1], "abcdef"), "row 4 does not hold one value per")
    error = _refused(NAMES, ((*ROWS[0][:-1], object()), *ROWS[1:]), "cannot be hashed")
    assert isinstance(error.__cause__, PublicationError)
    _refused(NAMES, ((*ROWS[0][:2], math.nan, *ROWS[0][3:]), *ROWS[1:]), "cannot be hashed")


def test_expected_content_is_checked() -> None:
    with pytest.raises(TypeError):
        verify_rows(NAMES, ROWS, content_sha256_of(_source()))  # type: ignore[arg-type]
    for changes in (
        {"label": ""},
        {"columns": ()},
        {"columns": ["key"]},
        {"columns": ("",)},
        {"rows": -1},
        {"policy": "preferred"},
        {"locations": [LABEL]},
    ):
        with pytest.raises(TypeError):
            _expected(**changes)
    with pytest.raises(ValueError, match="full lowercase SHA-256"):
        _expected(content_sha256="latest")
    # Without locations, the error names the label alone.
    with pytest.raises(VerificationFailed) as raised:
        verify_rows(NAMES, ROWS[:-1], _expected(locations=(), policy=None))
    assert raised.value.locations == (LABEL,) and raised.value.policy is None


def test_expected_content_of_a_placement_s_serving_copy(published: Published) -> None:
    entry = _entries(published)[DATASETS[0]]
    sha256 = entry.parquet_sha256
    content = content_sha256_of_parquet(published.archive / artifact_key(sha256))
    rows = rows_location(P2, content)
    canonical = location(P1, sha256)
    placement = Placement("e" * 64, entry, (canonical, rows), content)
    expected = ExpectedContent.of(placement, rows, policy=Policy.REMOTE)
    assert expected.columns == tuple(name for name, _ in entry.definition.columns)
    assert (expected.rows, expected.content_sha256, expected.label) == (
        entry.rows,
        content,
        rows.label,
    )
    with pytest.raises(ValueError, match="never read as rows"):
        ExpectedContent.of(placement, canonical)
    with pytest.raises(ValueError, match="lists no"):
        ExpectedContent.of(placement, rows_location(P1, content))
    with pytest.raises(ValueError, match="never read as rows"):
        ExpectedContent.of(Placement("e" * 64, entry, (canonical, rows)), rows)
    with pytest.raises(ValueError, match="differs from the table's content_sha256"):
        ExpectedContent.of(Placement("e" * 64, entry, (canonical, rows), "f" * 64), rows)
    with pytest.raises(TypeError):
        ExpectedContent.of(entry, rows)  # type: ignore[arg-type]
    table = TablePlacement(entry.definition.dataset_id, sha256, (canonical, rows), content)
    assert table.content_sha256 == content
    assert [item.dataset_id for item in placed(published, (P1, "canonical"))] == list(DATASETS)
