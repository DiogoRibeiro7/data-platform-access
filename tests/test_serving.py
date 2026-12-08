"""Serving copies read as rows: the RowReader contract and read_serving, with in-memory readers.

No concrete reader is registered by the package. Each test reads a serving copy through a fake
:class:`RowReader` that holds the rows a real copy would (read from the canonical Parquet by
connectors' ``read_parquet_rows``), or a tampered version of them: matching rows, one changed
value, a missing or reordered column, an extra row, the size and row limits refused before
anything is read, projections and filters applied after verification, errors that carry no
host, and the router moving on after a serving copy that does not verify only as A7 allows.
Every test runs inside the network guard with nothing allowed.
"""

from __future__ import annotations

from collections.abc import Callable, Iterator, Sequence
from dataclasses import dataclass, field
from pathlib import Path

import pyarrow.parquet as pq
import pytest
from data_platform_connectors.parquet import read_parquet_rows
from data_platform_core.config.providers import Capability
from data_platform_lakehouse.archive.catalogue import TableEntry, parse_manifest
from support.curated_archive import COUNTS, DATASETS, OBSERVATIONS, Published, build_archive
from support.network_guard import NetworkGuard, network_guard
from support.placed_archive import (
    NAMESPACE,
    P1,
    P2,
    ROWS_ENGINE,
    ROWS_FORMAT,
    artifact_key,
    isolated_providers,
    location,
    rows_location,
    table_content,
)

from data_platform_access import targets as targets_module
from data_platform_access.errors import (
    PolicyNotSupported,
    PolicyRefused,
    ResolutionError,
    VerificationFailed,
)
from data_platform_access.placements import (
    BaseCatalogue,
    Location,
    Placement,
    TablePlacement,
    encode,
    identity_of,
    parse,
)
from data_platform_access.policy import Policy
from data_platform_access.router import Health, Request, Router
from data_platform_access.serving import (
    MAX_SERVING_BYTES,
    MAX_SERVING_ROWS,
    RowReader,
    ServingTable,
    check_limits,
    read_serving,
)
from data_platform_access.targets import ReaderSpec, Targets, TargetSetting, register_reader

SECRETS = (
    "db.example.invalid",
    "example-password",
    "password=",
    "token=",
    "?sslmode",
    "/example-directory",
)
"""What a reader's error or setting could hold, which no message may show."""
CACHE = "cache /example/curated"


@dataclass
class FakeReader:
    """An in-memory RowReader: the rows a serving copy holds, by dataset."""

    tables: dict[str, tuple[Sequence[str], Sequence[Sequence[object]]]]
    provider_id: str = P2
    least_privilege: bool | None = True
    error: Exception | None = None
    calls: list[tuple[str, str, ServingTable]] = field(default_factory=list)

    def read_rows(
        self, setting: TargetSetting, location: Location, table: ServingTable
    ) -> tuple[Sequence[str], Sequence[Sequence[object]]]:
        self.calls.append((setting.provider_id, location.label, table))
        if self.error is not None:
            raise self.error
        return self.tables[table.dataset_id]


@dataclass(frozen=True)
class Served:
    base: Published
    placements: dict[str, Placement]
    """P1 canonical (the Parquet artifact), P2 a serving copy as rows, with a content receipt."""
    rows: dict[str, tuple[tuple[str, ...], tuple[tuple[object, ...], ...]]]
    """Each table's names and rows, read from its canonical Parquet."""

    def path(self, dataset: str) -> Path:
        return self.base.archive / artifact_key(self.base.parquet(dataset))


@pytest.fixture(scope="module")
def served(tmp_path_factory: pytest.TempPathFactory) -> Served:
    root = tmp_path_factory.mktemp("serving")
    base = build_archive(root / "work", root / "archive")
    raw = (base.archive / f"catalog/v2/{base.catalog_sha256}.json").read_bytes()
    entries = parse_manifest(raw, base.catalog_sha256)
    tables = [
        TablePlacement(
            dataset,
            base.parquet(dataset),
            (location(P1, base.parquet(dataset)), rows_location(P2, table_content(base, dataset))),
            table_content(base, dataset),
        )
        for dataset in DATASETS
    ]
    payload = encode(BaseCatalogue(NAMESPACE, base.catalog_sha256), tables)
    catalogue = parse(payload, identity_of(payload), lambda _: entries)
    rows: dict[str, tuple[tuple[str, ...], tuple[tuple[object, ...], ...]]] = {}
    by_id: dict[str, TableEntry] = {entry.definition.dataset_id: entry for entry in entries}
    for dataset in DATASETS:
        entry = by_id[dataset]
        path = base.archive / artifact_key(base.parquet(dataset))
        names = tuple(name for name, _ in entry.definition.columns)
        rows[dataset] = (names, read_parquet_rows(path, entry.definition.columns, entry.rows))
    return Served(base, {item.dataset_id: item for item in catalogue.placements}, rows)


@pytest.fixture(autouse=True)
def _offline() -> Iterator[NetworkGuard]:
    with network_guard() as guard:
        yield guard
    assert guard.blocked == []


def _reader(served: Served, **changes: object) -> FakeReader:
    tables = {dataset: (list(names), list(rows)) for dataset, (names, rows) in served.rows.items()}
    return FakeReader(tables, **changes)  # type: ignore[arg-type]


def _setting(provider: str = P2) -> TargetSetting:
    variable = targets_module.target_variable(provider)
    return TargetSetting(provider, variable, "example", "example-directory")


def _read(
    served: Served,
    reader: FakeReader,
    dataset: str = COUNTS,
    *,
    policy: Policy | str = "preferred",
    **options: object,
) -> object:
    placement = served.placements[dataset]
    serving = placement.named(P2)
    assert serving is not None
    return read_serving(
        placement,
        serving,
        reader,
        _setting(),
        policy=policy,
        locations=(CACHE,),
        **options,  # type: ignore[arg-type]
    )


def _clean(error: BaseException) -> None:
    text = str(error)
    for secret in SECRETS:
        assert secret not in text, text


# Verified reads ------------------------------------------------------------------------------


@pytest.mark.parametrize("dataset", DATASETS)
def test_matching_rows_are_the_canonical_table_in_the_declared_order_and_types(
    served: Served, dataset: str
) -> None:
    reader = _reader(served)
    result = _read(served, reader, dataset)
    placement = served.placements[dataset]
    canonical = pq.read_table(served.path(dataset))
    # The catalogue declares names and types, not nullability, so the fields are nullable.
    assert result.value.schema.names == canonical.schema.names  # type: ignore[attr-defined]
    assert result.value.schema.types == canonical.schema.types  # type: ignore[attr-defined]
    assert all(field.nullable for field in result.value.schema)  # type: ignore[attr-defined]
    assert result.value.to_pydict() == canonical.to_pydict()  # type: ignore[attr-defined]
    (record,) = result.records  # type: ignore[attr-defined]
    described = record.describe()
    assert described == {
        "schema_version": 2,
        "dataset_id": dataset,
        "catalog_sha256": placement.catalog_sha256,
        "artifact_sha256": served.base.parquet(dataset),
        "content_sha256": placement.content_sha256,
        "size_bytes": placement.entry.size_bytes,
        "policy": "preferred",
        "provider_id": P2,
        "role": "serving",
        "transport": "archive",
        "from_cache": False,
        "verified": True,
        "least_privilege": True,
    }
    # The reader read the whole table once, given its identity and declared columns.
    ((provider, label, table),) = reader.calls
    assert (provider, label) == (P2, f"location {P2} (serving, {ROWS_ENGINE}/{ROWS_FORMAT})")
    assert table == ServingTable.of(placement)
    assert table.columns == tuple(placement.entry.definition.columns)
    assert table.content_sha256 == table_content(served.base, dataset)


def test_rows_in_another_order_verify_and_are_returned_in_that_order(served: Served) -> None:
    reader = _reader(served)
    names, rows = served.rows[COUNTS]
    reader.tables[COUNTS] = (names, list(reversed(rows)))
    result = _read(served, reader, policy="remote")
    assert result.value.num_rows == len(rows)  # type: ignore[attr-defined]
    assert result.records[0].policy is Policy.REMOTE  # type: ignore[attr-defined]


def test_projections_and_filters_apply_after_the_whole_table_is_verified(served: Served) -> None:
    reader = _reader(served)
    result = _read(
        served, reader, columns=["count"], filters=[("region", "==", "north")], policy="remote"
    )
    table = result.value  # type: ignore[attr-defined]
    assert table.column_names == ["count"] and table.num_rows == 2
    assert table.column("count").to_pylist() == [3, 5]
    # The reader was asked for the whole table: nothing was pushed down.
    ((_, _, asked),) = reader.calls
    assert asked.column_names == ("region", "year", "count") and asked.rows == 3
    # A filtered subset of a copy whose other rows differ never verifies.
    names, rows = served.rows[COUNTS]
    tampered = _reader(served)
    tampered.tables[COUNTS] = (names, [row for row in rows if row[0] == "north"])
    with pytest.raises(VerificationFailed, match="2 row\\(s\\) where the table declares 3"):
        _read(served, tampered, filters=[("region", "==", "north")])


def test_an_unknown_column_is_refused_before_anything_is_read(served: Served) -> None:
    reader = _reader(served)
    with pytest.raises(ResolutionError, match="has no column 'missing'"):
        _read(served, reader, columns=["missing"])
    with pytest.raises(ResolutionError, match="has no column"):
        _read(served, reader, filters=[("missing", "==", 1)])
    with pytest.raises(TypeError):
        _read(served, reader, columns="count")
    assert reader.calls == []


# Rows that do not verify ---------------------------------------------------------------------


def _tampered(
    served: Served, dataset: str = COUNTS
) -> tuple[FakeReader, list[str], list[list[object]]]:
    reader = _reader(served)
    names, rows = served.rows[dataset]
    values = [list(row) for row in rows]
    reader.tables[dataset] = (list(names), values)
    return reader, list(names), values


def _refused(served: Served, reader: FakeReader, message: str, dataset: str = COUNTS) -> None:
    with pytest.raises(VerificationFailed, match=message) as raised:
        _read(served, reader, dataset)
    error = raised.value
    label = f"location {P2} (serving, {ROWS_ENGINE}/{ROWS_FORMAT})"
    assert error.policy == "preferred" and error.locations == (CACHE, label)
    assert label in str(error)
    _clean(error)
    assert len(reader.calls) == 1


def test_one_changed_value_is_verification_failed(served: Served) -> None:
    reader, _, values = _tampered(served)
    values[1][2] = 40
    _refused(served, reader, "canonical content hash is [0-9a-f]{64}, not the table's")


def test_a_value_shaped_like_a_host_is_never_shown(served: Served) -> None:
    reader, _, values = _tampered(served)
    values[0][0] = "https://user:example-password@db.example.invalid:3306/x?sslmode=require"
    _refused(served, reader, "content hash")


@pytest.mark.parametrize(
    ("change", "message"),
    [
        (lambda names: names[:2], "has 2 column\\(s\\) where the table declares 3"),
        (lambda names: [names[1], names[0], names[2]], "column 1 is not the declared region"),
        (lambda names: [*names, "extra"], "1 column\\(s\\) follow the declared ones"),
    ],
    ids=["a missing column", "reordered columns", "an extra column"],
)
def test_columns_other_than_the_declared_ones_are_verification_failed(
    served: Served, change: Callable[[list[str]], list[str]], message: str
) -> None:
    reader, names, values = _tampered(served)
    width = len(change(names))
    reader.tables[COUNTS] = (change(names), [row[:width] + [0] * (width - 3) for row in values])
    _refused(served, reader, message)


def test_an_extra_row_is_verification_failed(served: Served) -> None:
    reader, _, values = _tampered(served)
    values.append(list(values[0]))
    _refused(served, reader, "4 row\\(s\\) where the table declares 3")


def test_values_that_hash_alike_but_are_not_their_declared_type_are_refused(
    served: Served,
) -> None:
    # The canonical hash writes a float as its repr: "1.5" hashes as 1.5 does. The declared
    # DOUBLE column refuses it when the verified rows become Arrow.
    reader, _, values = _tampered(served, OBSERVATIONS)
    assert values[0][1] == 1.5
    values[0][1] = "1.5"
    _refused(
        served, reader, "match the content hash but not the declared column types", OBSERVATIONS
    )


def test_a_reader_that_returns_something_else_is_verification_failed(served: Served) -> None:
    cases: tuple[object, ...] = ([], ("names",), "rows", (["region"], "rows", 1))
    for returned in cases:
        reader = _reader(served)
        reader.tables[COUNTS] = returned  # type: ignore[assignment]
        _refused(served, reader, "column names and rows|not a sequence|declares 3")


# Errors of the reader carry no host ----------------------------------------------------------


def test_a_reader_s_error_is_a_resolution_error_naming_only_its_type(served: Served) -> None:
    cause = ConnectionError(
        "could not connect to db.example.invalid:3306 (user example, password=example-password, "
        "token=abc, ?sslmode=require)"
    )
    reader = _reader(served, error=cause)
    with pytest.raises(ResolutionError, match="could not be read \\(ConnectionError\\)") as raised:
        _read(served, reader)
    error = raised.value
    assert error.__cause__ is cause and error.policy == "preferred"
    _clean(error)
    # An AccessError the reader raises is raised as it is.
    failure = VerificationFailed("example", policy="preferred")
    with pytest.raises(VerificationFailed) as again:
        _read(served, _reader(served, error=failure))
    assert again.value is failure


def test_the_target_setting_s_argument_is_never_shown(served: Served) -> None:
    assert "example-directory" not in repr(_setting())
    reader, _, values = _tampered(served)
    values[0][2] = 99
    with pytest.raises(VerificationFailed) as raised:
        _read(served, reader)
    _clean(raised.value)


# Limits and policies, before anything is read ------------------------------------------------


def test_the_size_and_row_limits_are_checked_before_anything_is_read(served: Served) -> None:
    placement = served.placements[COUNTS]
    size, rows = placement.entry.size_bytes, placement.entry.rows
    reader = _reader(served)
    with pytest.raises(PolicyRefused, match=f"is {size} bytes .* over the {size - 1}-byte limit"):
        _read(served, reader, max_bytes=size - 1)
    with pytest.raises(PolicyRefused, match=f"has {rows} rows, over the {rows - 1}-row limit"):
        _read(served, reader, max_rows=rows - 1)
    assert reader.calls == []
    # At the limits, the read proceeds.
    _read(served, reader, max_bytes=size, max_rows=rows)
    assert len(reader.calls) == 1
    assert MAX_SERVING_BYTES == 64 * 1024 * 1024 and MAX_SERVING_ROWS == 2_000_000


def test_check_limits_alone_refuses_before_a_reader_is_built(served: Served) -> None:
    placement = served.placements[COUNTS]
    serving = placement.named(P2)
    assert serving is not None
    assert check_limits(placement, serving, policy="remote") is Policy.REMOTE
    with pytest.raises(PolicyRefused) as raised:
        check_limits(placement, serving, policy="preferred", max_rows=1, locations=(CACHE,))
    assert raised.value.locations == (CACHE, serving.label)
    for name in ("max_bytes", "max_rows"):
        for value in (0, -1, True, 1.5):
            with pytest.raises(ValueError, match=name):
                check_limits(placement, serving, policy="preferred", **{name: value})  # type: ignore[arg-type]


@pytest.mark.parametrize("policy", ["offline", "canonical"])
def test_a_serving_copy_is_read_only_under_preferred_or_remote(served: Served, policy: str) -> None:
    reader = _reader(served)
    with pytest.raises(PolicyRefused, match="read only under preferred or remote") as raised:
        _read(served, reader, policy=policy)
    assert raised.value.policy == policy and reader.calls == []


@pytest.mark.parametrize("policy", ["local", "hybrid"])
def test_unsupported_policies_are_refused_not_replaced(served: Served, policy: str) -> None:
    reader = _reader(served)
    with pytest.raises(PolicyNotSupported):
        _read(served, reader, policy=policy)
    assert reader.calls == []


# Bad arguments -------------------------------------------------------------------------------


def test_only_a_content_verified_serving_copy_of_the_table_is_read_as_rows(
    served: Served,
) -> None:
    placement = served.placements[COUNTS]
    serving = placement.named(P2)
    canonical = placement.canonical
    assert serving is not None
    reader = _reader(served)
    calls: list[Callable[[], object]] = [
        lambda: read_serving(placement, canonical, reader, _setting(P1), policy="preferred"),
        lambda: read_serving(
            placement, rows_location(P1, "c" * 64), reader, _setting(), policy="preferred"
        ),
        lambda: read_serving(placement, serving, reader, _setting(P1), policy="preferred"),
        lambda: read_serving(
            placement, serving, _reader(served, provider_id=P1), _setting(), policy="preferred"
        ),
        lambda: read_serving(
            Placement(placement.catalog_sha256, placement.entry, placement.locations),
            serving,
            reader,
            _setting(),
            policy="preferred",
        ),
    ]
    for call in calls:
        with pytest.raises(ValueError):
            call()
    with pytest.raises(TypeError, match="RowReader"):
        read_serving(placement, serving, object(), _setting(), policy="preferred")  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="TargetSetting"):
        read_serving(placement, serving, reader, "setting", policy="preferred")  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        read_serving(placement.entry, serving, reader, _setting(), policy="preferred")  # type: ignore[arg-type]
    assert reader.calls == []
    assert isinstance(reader, RowReader)
    with pytest.raises(ValueError, match="records no content_sha256"):
        ServingTable.of(Placement(placement.catalog_sha256, placement.entry, (canonical,)))


# Under the router ----------------------------------------------------------------------------


@pytest.fixture
def row_reader_installed(monkeypatch: pytest.MonkeyPatch) -> None:
    """A row reader for the example engine and format, in a reader registry of the test's own.

    Its factory is never called here: the router only checks that a reader is installed.
    """
    isolated_providers(monkeypatch)
    monkeypatch.setattr(targets_module, "_readers", dict(targets_module._readers))

    def factory(*args: object) -> object:
        raise AssertionError("built")

    register_reader(ReaderSpec(ROWS_ENGINE, ROWS_FORMAT, Capability.RELATIONAL_SQL, factory))


def _request(served: Served, policy: str, provider: str | None = None) -> Request:
    placement = served.placements[COUNTS]
    return Request(
        dataset_id=COUNTS,
        catalog_sha256=placement.catalog_sha256,
        policy=policy,  # type: ignore[arg-type]
        size_bytes=placement.entry.size_bytes,
        cached=False,
        provider_id=provider,
    )


@pytest.mark.usefixtures("row_reader_installed")
def test_preferred_moves_on_after_a_serving_copy_that_does_not_verify(served: Served) -> None:
    placement = served.placements[COUNTS]
    router = Router(Targets({}), health={P2: Health.HEALTHY})
    route = router.route(_request(served, "preferred"), placement, cache_location=CACHE)
    assert [item.provider_id for item in route.candidates] == [P2, P1]
    reader, _, values = _tampered(served)
    values[0][2] = 99
    tried: list[str] = []

    def attempt(item: Location) -> str:
        tried.append(item.provider_id)
        if item.provider_id == P2:
            read_serving(placement, item, reader, _setting(), policy="preferred")
        return "the canonical Parquet"

    chosen, value = router.read(route, attempt, cache_location=CACHE)
    assert (chosen.provider_id, value, tried) == (P1, "the canonical Parquet", [P2, P1])


@pytest.mark.usefixtures("row_reader_installed")
def test_remote_raises_a_serving_copy_that_does_not_verify(served: Served) -> None:
    placement = served.placements[COUNTS]
    router = Router(Targets({}))
    route = router.route(_request(served, "remote", P2), placement, cache_location=CACHE)
    reader, _, values = _tampered(served)
    values[0][2] = 99
    tried: list[str] = []

    def attempt(item: Location) -> str:
        tried.append(item.provider_id)
        read_serving(placement, item, reader, _setting(), policy="remote")
        return "read"

    with pytest.raises(VerificationFailed):
        router.read(route, attempt, cache_location=CACHE)
    assert tried == [P2]


@pytest.mark.usefixtures("row_reader_installed")
def test_a_limit_refused_stops_preferred(served: Served) -> None:
    placement = served.placements[COUNTS]
    router = Router(Targets({}), health={P2: Health.HEALTHY})
    route = router.route(_request(served, "preferred"), placement, cache_location=CACHE)
    reader = _reader(served)
    tried: list[str] = []

    def attempt(item: Location) -> str:
        tried.append(item.provider_id)
        read_serving(placement, item, reader, _setting(), policy="preferred", max_rows=1)
        return "read"

    with pytest.raises(PolicyRefused, match="row limit"):
        router.read(route, attempt, cache_location=CACHE)
    assert tried == [P2] and reader.calls == []


def test_without_an_installed_reader_the_router_refuses_the_serving_copy(served: Served) -> None:
    placement = served.placements[COUNTS]
    route = Router(Targets({})).route(
        _request(served, "preferred"), placement, cache_location=CACHE
    )
    assert [item.provider_id for item in route.candidates] == [P1]
    refused = [item for item in route.considered if item.refused_by is not None]
    assert [(item.location.provider_id, item.refused_by) for item in refused] == [(P2, "reader")]
