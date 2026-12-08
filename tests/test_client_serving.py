"""The client reading serving copies as rows, end to end through DataClient.load and stream.

A fake :class:`~data_platform_access.serving.RowReader` is registered with ``register_reader``
for an example engine and format, in a reader registry of the test's own, exactly as A8 to A10
register theirs; nothing in the client or the router knows it. A placement catalogue lists
every table at P1 (canonical, the Parquet artifact in a local directory) and at P2 (a serving
copy of rows, with a content receipt). The fake reader holds the rows read from the canonical
Parquet, or a tampered copy. Every test runs inside the network guard with nothing allowed.
"""

from __future__ import annotations

from collections.abc import Iterator, Mapping, Sequence
from dataclasses import dataclass, field
from pathlib import Path

import pyarrow as pa
import pytest
from data_platform_core.config.providers import Capability
from support.curated_archive import COUNTS, DATASETS, OBSERVATIONS, Published, build_archive
from support.network_guard import NetworkGuard, network_guard
from support.placed_archive import (
    P1,
    P2,
    ROWS_ENGINE,
    ROWS_FORMAT,
    Opened,
    artifact_key,
    isolated_providers,
    location,
    provider_copy,
    publish_placements,
    record_locations,
    rows_location,
    table_content,
)

from data_platform_access import targets as targets_module
from data_platform_access.cache import CacheConfig, EntryKind
from data_platform_access.client import ArchiveLocation, DataClient
from data_platform_access.content import parquet_rows
from data_platform_access.errors import (
    NotInCache,
    PolicyRefused,
    ResolutionError,
    VerificationFailed,
)
from data_platform_access.placements import Location, TablePlacement
from data_platform_access.router import Health, Router
from data_platform_access.serving import ServingTable
from data_platform_access.targets import (
    TARGETS_VARIABLE,
    ReaderSpec,
    Targets,
    TargetSetting,
    register_reader,
    target_variable,
)

ROWS_SETTING = "example-sql:db.example.invalid:3306/example?password=example-password"
"""P2's target setting: a kind, and an argument shaped like a connection string (never shown)."""
SECRETS = ("db.example.invalid", "example-password", "password=", "3306/example")
"""What P2's setting or its reader's errors hold, which no message may show."""


@dataclass(frozen=True)
class Placed:
    base: Published
    version: str
    """Every table at P1 (canonical) and P2 (rows, with a content receipt)."""
    p1: Path
    rows: dict[str, tuple[tuple[str, ...], tuple[tuple[object, ...], ...]]]
    """Each table's names and rows, read from its canonical Parquet."""

    def size(self, dataset: str) -> int:
        return self.base.size(dataset)


@dataclass
class FakeRowReader:
    """An in-memory RowReader of P2: the rows its copy holds, by dataset."""

    tables: dict[str, tuple[Sequence[str], Sequence[Sequence[object]]]]
    provider_id: str = P2
    least_privilege: bool | None = True
    error: Exception | None = None
    calls: list[tuple[str, str, tuple[str, ...]]] = field(default_factory=list)
    """``(provider ID, setting kind, declared column names)`` of every read."""

    def read_rows(
        self, setting: TargetSetting, location: Location, table: ServingTable
    ) -> tuple[Sequence[str], Sequence[Sequence[object]]]:
        self.calls.append((setting.provider_id, setting.kind, table.column_names))
        if self.error is not None:
            raise self.error
        return self.tables[table.dataset_id]


@dataclass
class NotRows:
    """A reader that is not a RowReader: it has no read_rows."""

    provider_id: str = P2
    least_privilege: bool | None = None


@dataclass
class Installed:
    """The reader the registered factory gives, and every factory call."""

    reader: object
    built: list[tuple[str, str, bool]] = field(default_factory=list)
    """``(provider ID, setting kind, least privilege required)`` of every reader built."""


@pytest.fixture(scope="module")
def placed(tmp_path_factory: pytest.TempPathFactory) -> Placed:
    root = tmp_path_factory.mktemp("client-serving")
    base = build_archive(root / "work", root / "archive")
    p1 = provider_copy(base, root / "providers" / P1)
    tables = []
    for dataset in DATASETS:
        sha256, content = base.parquet(dataset), table_content(base, dataset)
        located = (location(P1, sha256), rows_location(P2, content))
        tables.append(TablePlacement(dataset, sha256, located, content))
    version = publish_placements(base, tables)
    rows = {
        dataset: parquet_rows(base.archive / artifact_key(base.parquet(dataset)))
        for dataset in DATASETS
    }
    return Placed(base, version, p1, rows)


@pytest.fixture(autouse=True)
def _offline() -> Iterator[NetworkGuard]:
    with network_guard() as guard:
        yield guard
    assert guard.blocked == []


@pytest.fixture
def opened(monkeypatch: pytest.MonkeyPatch) -> Opened:
    return record_locations(monkeypatch)


@pytest.fixture
def installed(monkeypatch: pytest.MonkeyPatch, placed: Placed) -> Installed:
    """The fake RowReader registered for the example engine and format, as A8 to A10 do."""
    isolated_providers(monkeypatch)
    monkeypatch.setattr(targets_module, "_readers", dict(targets_module._readers))
    tables: dict[str, tuple[Sequence[str], Sequence[Sequence[object]]]] = {
        dataset: (names, [list(row) for row in rows])
        for dataset, (names, rows) in placed.rows.items()
    }
    state = Installed(FakeRowReader(tables))

    def factory(
        setting: TargetSetting, environ: Mapping[str, str], require_least_privilege: bool
    ) -> object:
        state.built.append((setting.provider_id, setting.kind, require_least_privilege))
        return state.reader

    register_reader(ReaderSpec(ROWS_ENGINE, ROWS_FORMAT, Capability.RELATIONAL_SQL, factory))
    return state


def _reader(installed: Installed) -> FakeRowReader:
    reader = installed.reader
    assert isinstance(reader, FakeRowReader)
    return reader


def _settings(placed: Placed) -> dict[str, str]:
    return {
        TARGETS_VARIABLE: f"{P1},{P2}",
        target_variable(P1): f"local:{placed.p1}",
        target_variable(P2): ROWS_SETTING,
    }


def _client(
    root: Path,
    placed: Placed,
    *,
    health: Mapping[str, Health] | None = None,
    **limits: int,
) -> DataClient:
    router = Router(Targets(_settings(placed)), health=dict(health or {}))
    return DataClient(
        cache=CacheConfig(raw_dir=root / "raw", curated_dir=root / "curated", **limits),
        archive=ArchiveLocation.local(placed.base.archive),
        router=router,
    )


def _canonical(root: Path, placed: Placed, dataset: str, **kwargs: object) -> pa.Table:
    """The table read from its canonical Parquet, by a client of its own."""
    result = _client(root / "canonical", placed).load(dataset, version=placed.version, **kwargs)  # type: ignore[arg-type]
    assert result.records[0].provider_id == P1
    return result.value


def _same(found: pa.Table, expected: pa.Table) -> None:
    """The same names, types and values (the catalogue declares no nullability)."""
    assert found.schema.names == expected.schema.names
    assert found.schema.types == expected.schema.types
    assert found.to_pydict() == expected.to_pydict()


def _never_shown(error: BaseException) -> None:
    text = f"{error} {error!r}"
    for secret in SECRETS:
        assert secret not in text, text


def _uncached(client: DataClient, placed: Placed, dataset: str) -> bool:
    return not client.cache.path(EntryKind.PARQUET, placed.base.parquet(dataset)).exists()


# Remote: the named serving copy, verified -----------------------------------------------------


@pytest.mark.parametrize("dataset", DATASETS)
def test_remote_reads_the_serving_copy_verified_and_equal_to_the_canonical_read(
    tmp_path: Path, placed: Placed, installed: Installed, opened: Opened, dataset: str
) -> None:
    client = _client(tmp_path, placed)
    result = client.load(dataset, version=placed.version, policy="remote", provider=P2)
    (record,) = result.records
    assert record.describe() == {
        "schema_version": 2,
        "dataset_id": dataset,
        "catalog_sha256": placed.version,
        "artifact_sha256": placed.base.parquet(dataset),
        "content_sha256": table_content(placed.base, dataset),
        "size_bytes": placed.size(dataset),
        "policy": "remote",
        "provider_id": P2,
        "role": "serving",
        "transport": "archive",
        "from_cache": False,
        "verified": True,
        "least_privilege": True,
    }
    # The reader was built from P2's setting and read the whole table once; nothing was cached.
    assert installed.built == [(P2, "example-sql", False)]
    assert _reader(installed).calls == [(P2, "example-sql", placed.rows[dataset][0])]
    assert _uncached(client, placed, dataset)
    assert opened.artifacts == [] and opened.targets == [P2]
    # A serving read is never cached, so the next one reads the copy again.
    client.load(dataset, version=placed.version, policy="remote", provider=P2)
    assert len(_reader(installed).calls) == 2
    _same(result.value, _canonical(tmp_path, placed, dataset))


def test_columns_and_filters_are_applied_after_verification(
    tmp_path: Path, placed: Placed, installed: Installed
) -> None:
    client = _client(tmp_path, placed)
    asked = {"columns": ["count", "region"], "filters": [("year", "==", 2020)]}
    result = client.load(
        COUNTS,
        version=placed.version,
        policy="remote",
        provider=P2,
        **asked,  # type: ignore[arg-type]
    )
    _same(result.value, _canonical(tmp_path, placed, COUNTS, **asked))
    assert result.value.num_rows < len(placed.rows[COUNTS][1])
    # The reader is asked for the whole table, in the declared columns, either way.
    declared = placed.rows[COUNTS][0]
    assert _reader(installed).calls == [(P2, "example-sql", declared)]
    client.load(COUNTS, version=placed.version, policy="remote", provider=P2)
    assert _reader(installed).calls == [(P2, "example-sql", declared)] * 2


def test_stream_builds_batches_from_the_verified_rows(
    tmp_path: Path, placed: Placed, installed: Installed
) -> None:
    client = _client(tmp_path, placed)
    result = client.stream(
        COUNTS,
        version=placed.version,
        policy="remote",
        provider=P2,
        columns=["region"],
        batch_size=2,
    )
    (record,) = result.records
    assert (record.schema_version, record.provider_id, record.role) == (2, P2, "serving")
    batches = list(result.value)
    assert [batch.num_rows for batch in batches] == [2, 1]
    _same(pa.Table.from_batches(batches), _canonical(tmp_path, placed, COUNTS, columns=["region"]))
    assert _reader(installed).calls == [(P2, "example-sql", placed.rows[COUNTS][0])]


def test_unknown_columns_are_refused_before_the_reader_is_built(
    tmp_path: Path, placed: Placed, installed: Installed
) -> None:
    client = _client(tmp_path, placed)
    with pytest.raises(ResolutionError, match="has no column"):
        client.load(COUNTS, version=placed.version, policy="remote", provider=P2, columns=["x"])
    assert installed.built == [] and _reader(installed).calls == []


# A copy that does not verify ------------------------------------------------------------------


def _tamper(installed: Installed) -> None:
    rows = _reader(installed).tables[COUNTS][1]
    rows[0][2] = 987654321  # type: ignore[index]


def test_remote_raises_rows_that_do_not_verify_and_never_moves_on(
    tmp_path: Path, placed: Placed, installed: Installed, opened: Opened
) -> None:
    _tamper(installed)
    client = _client(tmp_path, placed)
    with pytest.raises(VerificationFailed, match="do not verify") as raised:
        client.load(COUNTS, version=placed.version, policy="remote", provider=P2)
    error = raised.value
    assert error.policy == "remote"
    assert error.locations[-1] == f"location {P2} (serving, {ROWS_ENGINE}/{ROWS_FORMAT})"
    assert "987654321" not in str(error)
    _never_shown(error)
    assert P1 not in opened.targets and opened.artifacts == []
    assert _uncached(client, placed, COUNTS)


def test_preferred_moves_on_after_a_changed_value(
    tmp_path: Path, placed: Placed, installed: Installed, opened: Opened
) -> None:
    _tamper(installed)
    client = _client(tmp_path, placed, health={P2: Health.HEALTHY})
    result = client.load(COUNTS, version=placed.version, policy="preferred")
    (record,) = result.records
    assert (record.provider_id, record.role, record.schema_version) == (P1, "canonical", 1)
    assert record.content_sha256 is None
    assert len(_reader(installed).calls) == 1
    assert opened.targets == [P2, P1]
    _same(result.value, _canonical(tmp_path, placed, COUNTS))


def test_preferred_moves_on_after_a_reader_error_that_names_no_host(
    tmp_path: Path, placed: Placed, installed: Installed, opened: Opened
) -> None:
    reader = _reader(installed)
    reader.error = ConnectionError(
        "could not reach db.example.invalid:3306 password=example-password"
    )
    remote = _client(tmp_path / "remote", placed)
    with pytest.raises(ResolutionError, match=r"could not be read \(ConnectionError\)") as raised:
        remote.load(COUNTS, version=placed.version, policy="remote", provider=P2)
    _never_shown(raised.value)
    assert isinstance(raised.value.__cause__, ConnectionError)
    preferred = _client(tmp_path / "preferred", placed, health={P2: Health.HEALTHY})
    (record,) = preferred.load(COUNTS, version=placed.version, policy="preferred").records
    assert record.provider_id == P1
    assert opened.targets == [P2, P2, P1]


def test_preferred_reads_a_healthier_serving_copy_that_verifies(
    tmp_path: Path, placed: Placed, installed: Installed, opened: Opened
) -> None:
    client = _client(tmp_path, placed, health={P2: Health.HEALTHY})
    result = client.load(OBSERVATIONS, version=placed.version, policy="preferred")
    (record,) = result.records
    assert (record.provider_id, record.schema_version, record.policy) == (P2, 2, "preferred")
    assert P1 not in opened.targets and _uncached(client, placed, OBSERVATIONS)


# Policies that never reach a serving copy ------------------------------------------------------


def test_canonical_and_offline_never_call_the_reader(
    tmp_path: Path, placed: Placed, installed: Installed, opened: Opened
) -> None:
    client = _client(tmp_path, placed, health={P2: Health.HEALTHY})
    (record,) = client.load(COUNTS, version=placed.version, policy="canonical").records
    assert (record.provider_id, record.schema_version) == (P1, 1)
    (cached,) = client.load(COUNTS, version=placed.version, policy="offline").records
    assert cached.transport == "cache"
    with pytest.raises(NotInCache):
        client.stream(OBSERVATIONS, version=placed.version, policy="offline")
    client.verify_placements(placed.version, policy="canonical")
    assert installed.built == [] and _reader(installed).calls == []
    assert P2 not in opened.targets


def test_a_cached_table_is_served_from_the_cache_under_remote(
    tmp_path: Path, placed: Placed, installed: Installed
) -> None:
    client = _client(tmp_path, placed)
    client.load(COUNTS, version=placed.version, policy="canonical")
    (record,) = client.load(COUNTS, version=placed.version, policy="remote", provider=P2).records
    assert (record.transport, record.from_cache, record.schema_version) == ("cache", True, 1)
    assert _reader(installed).calls == []


# Refusals before anything is read ---------------------------------------------------------------


def test_an_installed_reader_that_is_not_a_row_reader_is_refused_before_reading(
    tmp_path: Path, placed: Placed, installed: Installed, opened: Opened
) -> None:
    installed.reader = NotRows()
    client = _client(tmp_path, placed)
    with pytest.raises(ResolutionError, match="is not a RowReader") as raised:
        client.load(COUNTS, version=placed.version, policy="remote", provider=P2)
    assert raised.value.policy == "remote"
    _never_shown(raised.value)
    assert installed.built == [(P2, "example-sql", False)]
    assert P1 not in opened.targets and _uncached(client, placed, COUNTS)
    # Under preferred the misconfigured copy is a failed location, and P1 is read instead.
    preferred = _client(tmp_path / "preferred", placed, health={P2: Health.HEALTHY})
    (record,) = preferred.load(COUNTS, version=placed.version, policy="preferred").records
    assert record.provider_id == P1


def test_the_limits_are_checked_before_the_target_is_opened(
    tmp_path: Path, placed: Placed, installed: Installed, opened: Opened
) -> None:
    limit = placed.size(COUNTS) - 1
    client = _client(tmp_path, placed, health={P2: Health.HEALTHY}, max_artifact_bytes=limit)
    for policy, provider in (("remote", P2), ("preferred", None)):
        with pytest.raises(PolicyRefused, match="byte limit of a serving read") as raised:
            client.load(COUNTS, version=placed.version, policy=policy, provider=provider)
        assert raised.value.policy == policy
    # Nothing was built or read, and preferred stopped: the canonical copy was never tried.
    assert installed.built == [] and _reader(installed).calls == []
    assert opened.targets == []


def test_the_path_output_never_reads_a_serving_copy(
    tmp_path: Path, placed: Placed, installed: Installed, opened: Opened
) -> None:
    client = _client(tmp_path, placed, health={P2: Health.HEALTHY})
    with pytest.raises(ResolutionError, match="holds no Parquet artifact"):
        client.load(COUNTS, version=placed.version, policy="remote", provider=P2, output="path")
    assert installed.built == [] and opened.targets == []
    result = client.load(COUNTS, version=placed.version, policy="preferred", output="path")
    assert result.records[0].provider_id == P1 and result.value.is_file()
    assert _reader(installed).calls == [] and opened.targets == [P1]


def test_a_provider_without_a_target_is_refused_without_its_setting_shown(
    tmp_path: Path, placed: Placed, installed: Installed
) -> None:
    settings = _settings(placed)
    settings[TARGETS_VARIABLE] = P1
    client = DataClient(
        cache=CacheConfig(raw_dir=tmp_path / "raw", curated_dir=tmp_path / "curated"),
        archive=ArchiveLocation.local(placed.base.archive),
        router=Router(Targets(settings)),
    )
    with pytest.raises(ResolutionError, match="has no usable target") as raised:
        client.load(COUNTS, version=placed.version, policy="remote", provider=P2)
    _never_shown(raised.value)
    assert installed.built == [] and _reader(installed).calls == []
