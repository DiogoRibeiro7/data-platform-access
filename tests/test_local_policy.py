"""The ``local`` policy (A10b): every read under ``local`` is the read under ``canonical``.

``local`` differs from ``canonical`` only where a federated query runs (``client.analytics``,
:mod:`test_analytics`). Here each read is made twice, by two clients with caches of their own,
under ``canonical`` and under ``local``: the same archive objects are read in the same order,
the values are equal, and the records differ in their policy only. A placement catalogue's
table is read from its one canonical location and nothing else; raw files are fetched through
the selected transport on a miss; the router routes ``local`` as ``canonical``; and ``hybrid``
stays :class:`~data_platform_access.errors.PolicyNotSupported` everywhere. Every test runs
inside the network guard with nothing allowed.
"""

from __future__ import annotations

import io
from collections.abc import Callable, Iterator
from pathlib import Path
from typing import Any

import pytest
from data_platform_lakehouse.archive.catalogue import TableEntry, parse_manifest
from support.curated_archive import (
    COUNTS,
    DATASETS,
    MEASUREMENTS,
    OBSERVATIONS,
    Published,
    PublishedPartitions,
    Recorded,
    build_archive,
    build_partitioned,
    record_archive,
)
from support.network_guard import NetworkGuard, network_guard
from support.placed_archive import P1, P2, isolated_providers, location
from support.raw_transports import Built, record_builds
from test_medium_blog_compatibility_registry import FakeOpener
from test_raw import ALPHA, BETA, _contract, _sha, _url

from data_platform_access.cache import Cache, CacheConfig, EntryKind
from data_platform_access.client import ArchiveLocation, DataClient
from data_platform_access.errors import (
    NotInCache,
    PolicyNotSupported,
    ResolutionError,
)
from data_platform_access.placements import Placement
from data_platform_access.policy import CANONICAL_READS, Policy, require_routed, require_supported
from data_platform_access.raw import RawFiles, RawTransportFactory
from data_platform_access.result import Retrieved
from data_platform_access.router import Health, Request, Router
from data_platform_access.targets import Targets

CACHE = "cache /example/curated"


@pytest.fixture(scope="module")
def published(tmp_path_factory: pytest.TempPathFactory) -> Published:
    root = tmp_path_factory.mktemp("local-policy")
    return build_archive(root / "work", root / "archive")


@pytest.fixture(scope="module")
def partitioned(tmp_path_factory: pytest.TempPathFactory) -> PublishedPartitions:
    root = tmp_path_factory.mktemp("local-partitions")
    return build_partitioned(root / "work", root / "archive", rows_per_shard=1)


@pytest.fixture(autouse=True)
def _offline() -> Iterator[NetworkGuard]:
    with network_guard() as guard:
        yield guard
    assert guard.blocked == []


@pytest.fixture
def recorded(monkeypatch: pytest.MonkeyPatch) -> Recorded:
    return record_archive(monkeypatch)


def _client(root: Path, archive: Path | None, policy: str) -> DataClient:
    return DataClient(
        cache=CacheConfig(raw_dir=root / "raw", curated_dir=root / "curated"),
        archive=None if archive is None else ArchiveLocation.local(archive),
        policy=policy,
    )


def _described(result: Retrieved[Any]) -> list[dict[str, object]]:
    """Every record's description, with its policy left out."""
    return [
        {key: value for key, value in record.describe().items() if key != "policy"}
        for record in result.records
    ]


def _both(
    root: Path, archive: Path, recorded: Recorded, read: Callable[[DataClient], Any]
) -> dict[str, tuple[Any, list[str]]]:
    """Run ``read`` under canonical, then local, each by a client with a cache of its own;
    each value with the archive objects its client read."""
    done: dict[str, tuple[Any, list[str]]] = {}
    for policy in ("canonical", "local"):
        start = len(recorded.reads)
        value = read(_client(root / policy, archive, policy))
        done[policy] = (value, recorded.reads[start:])
    return done


# The client ----------------------------------------------------------------------------------


@pytest.mark.parametrize("dataset", DATASETS)
def test_load_under_local_is_load_under_canonical(
    tmp_path: Path, published: Published, recorded: Recorded, dataset: str
) -> None:
    version = published.catalog_sha256
    archive = published.archive
    done = _both(tmp_path, archive, recorded, lambda client: client.load(dataset, version=version))
    (canonical, canonical_reads), (local, local_reads) = done["canonical"], done["local"]
    assert (
        local_reads
        == canonical_reads
        == [
            f"catalog/v2/{version}.json",
            f"parquet/v1/{published.parquet(dataset)}.parquet",
        ]
    )
    assert local.value.equals(canonical.value)
    assert _described(local) == _described(canonical)
    assert local.records[0].policy is Policy.LOCAL
    assert local.records[0].describe()["policy"] == "local"
    # Then from the cache, as canonical would.
    again = _client(tmp_path / "local", archive, "local").load(dataset, version=version)
    assert again.records[0].transport == "cache" and again.records[0].from_cache


def test_every_client_read_under_local_is_the_canonical_read(
    tmp_path: Path, published: Published, recorded: Recorded
) -> None:
    version = published.catalog_sha256

    def reads(client: DataClient) -> list[object]:
        streamed = client.stream(COUNTS, version=version, batch_size=1)
        return [
            [batch.to_pylist() for batch in streamed.value],
            client.describe(OBSERVATIONS, version=version),
            [(item.dataset_id, item.version) for item in client.list()],
            [(item.dataset_id, item.version) for item in client.search("example")],
            [(item.dataset_id, item.version) for item in client.versions(COUNTS)],
        ]

    done = _both(tmp_path, published.archive, recorded, reads)
    assert done["local"] == done["canonical"]
    assert done["local"][1], "the archive was read"


def test_relational_and_document_reads_under_local_are_the_canonical_reads(
    tmp_path: Path, published: Published, recorded: Recorded
) -> None:
    """A8's ``relational.select`` and A9's ``documents.find`` read through the client's session,
    so ``local`` reaches them as ``canonical`` does: from the canonical Parquet."""
    version = published.catalog_sha256

    def reads(client: DataClient) -> list[object]:
        selected = client.relational.select(COUNTS, version=version, limit=2)
        found = client.documents.find(OBSERVATIONS, version=version)
        return [
            selected.value.to_pylist(),
            _described(selected),
            found.value,
            _described(found),
            [record.policy.value for record in (*selected.records, *found.records)],
        ]

    done = _both(tmp_path, published.archive, recorded, reads)
    (canonical, canonical_reads), (local, local_reads) = done["canonical"], done["local"]
    assert local_reads == canonical_reads and local_reads
    assert local[:4] == canonical[:4]
    assert local[0] and local[2].total
    assert (canonical[4], local[4]) == (["canonical"] * 2, ["local"] * 2)


def test_partitions_under_local_are_read_as_under_canonical(
    tmp_path: Path, partitioned: PublishedPartitions, recorded: Recorded
) -> None:
    done = _both(
        tmp_path,
        partitioned.archive,
        recorded,
        lambda client: client.tables.partitions(
            MEASUREMENTS,
            version=partitioned.catalog_sha256,
            partition_set=partitioned.partition_set,
            values=(2021,),
        ),
    )
    (canonical, canonical_reads), (local, local_reads) = done["canonical"], done["local"]
    assert local_reads == canonical_reads and local_reads
    assert local.value.equals(canonical.value)
    assert _described(local) == _described(canonical)
    assert {record.policy for record in local.records} == {Policy.LOCAL}


def test_local_without_an_archive_reads_the_cache_only(
    tmp_path: Path, published: Published, recorded: Recorded
) -> None:
    client = _client(tmp_path, None, "local")
    with pytest.raises(NotInCache) as raised:
        client.load(COUNTS, version=published.catalog_sha256)
    assert raised.value.policy == "local" and recorded.stores == []


# Placement catalogues and the router ------------------------------------------------------------


@pytest.fixture(scope="module")
def entry(published: Published) -> TableEntry:
    raw = (published.archive / f"catalog/v2/{published.catalog_sha256}.json").read_bytes()
    (found,) = (
        item
        for item in parse_manifest(raw, published.catalog_sha256)
        if item.definition.dataset_id == COUNTS
    )
    return found


def _placement(entry: TableEntry) -> Placement:
    return Placement(
        "d" * 64,
        entry,
        (
            location(P1, entry.parquet_sha256, role="canonical"),
            location(P2, entry.parquet_sha256, role="serving"),
        ),
    )


def _request(policy: str) -> Request:
    selected: Any = policy
    return Request(
        dataset_id=COUNTS, catalog_sha256="d" * 64, policy=selected, size_bytes=10, cached=False
    )


def test_the_router_routes_local_to_the_one_canonical_location(
    entry: TableEntry, monkeypatch: pytest.MonkeyPatch
) -> None:
    isolated_providers(monkeypatch)
    router = Router(Targets({}), health={P1: Health.DEGRADED, P2: Health.HEALTHY})
    canonical = router.route(_request("canonical"), _placement(entry), cache_location=CACHE)
    local = router.route(_request("local"), _placement(entry), cache_location=CACHE)
    assert [item.provider_id for item in local.candidates] == [P1]
    assert local.candidates == canonical.candidates and not local.moves_on
    assert local.request.policy is Policy.LOCAL


def test_a_refused_canonical_location_under_local_is_named_as_under_canonical(
    entry: TableEntry, monkeypatch: pytest.MonkeyPatch
) -> None:
    isolated_providers(monkeypatch)
    router = Router(Targets({}), health={P1: Health.UNAVAILABLE, P2: Health.HEALTHY})
    with pytest.raises(ResolutionError, match="reported unavailable") as raised:
        router.route(_request("local"), _placement(entry), cache_location=CACHE)
    error = raised.value
    assert error.policy == "local"
    assert "canonical location only under local" in str(error)
    assert error.locations == (CACHE, f"location {P1} (canonical, s3/parquet)")


# Raw files ------------------------------------------------------------------------------------


@pytest.fixture
def built(monkeypatch: pytest.MonkeyPatch) -> Built:
    return record_builds(monkeypatch)


def test_raw_files_under_local_are_fetched_through_the_selected_transport(
    tmp_path: Path, built: Built
) -> None:
    files = [("a.csv", ALPHA), ("b.csv", BETA)]
    contract = _contract(tmp_path / "c.json", files)
    reports = {}
    for policy in ("canonical", "local"):
        cache = Cache(CacheConfig(raw_dir=tmp_path / policy / "raw", curated_dir=tmp_path / "c"))
        opener = FakeOpener({_url(name): payload for name, payload in files})
        raw = RawFiles(cache, transport=RawTransportFactory.registry(opener=opener), policy=policy)
        workspace = tmp_path / policy / "workspace"
        workspace.mkdir(parents=True)
        result = raw.materialise([contract], workspace)
        assert len(opener.requests) == 2
        reports[policy] = (result.value, [record.describe() for record in result.records])
        assert {record.policy for record in result.records} == {Policy(policy)}
        assert raw.resolve(_sha(ALPHA), len(ALPHA)).records[0].from_cache
    assert len(built.registry) == 2
    canonical, local = reports["canonical"], reports["local"]
    assert [{k: v for k, v in item.items() if k != "policy"} for item in local[1]] == [
        {k: v for k, v in item.items() if k != "policy"} for item in canonical[1]
    ]


def test_a_raw_miss_under_local_without_a_transport_is_not_in_cache(tmp_path: Path) -> None:
    cache = Cache(CacheConfig(raw_dir=tmp_path / "raw", curated_dir=tmp_path / "curated"))
    with pytest.raises(NotInCache) as raised:
        RawFiles(cache, policy="local").resolve(_sha(ALPHA), len(ALPHA))
    assert raised.value.policy == "local"
    cache.store(EntryKind.RAW, _sha(ALPHA), len(ALPHA), io.BytesIO(ALPHA))
    resolved = RawFiles(cache, policy="local").resolve(_sha(ALPHA), len(ALPHA))
    assert resolved.records[0].from_cache and resolved.records[0].policy is Policy.LOCAL


# Hybrid ---------------------------------------------------------------------------------------


def test_local_is_implemented_and_hybrid_stays_refused_everywhere(
    tmp_path: Path, published: Published, recorded: Recorded, entry: TableEntry
) -> None:
    assert require_supported("local") is Policy.LOCAL is require_routed("local")
    assert Policy.LOCAL in CANONICAL_READS
    cache = Cache(CacheConfig(raw_dir=tmp_path / "raw", curated_dir=tmp_path / "curated"))
    client = _client(tmp_path, published.archive, "local")
    calls: list[Callable[[], object]] = [
        lambda: require_supported("hybrid"),
        lambda: require_routed("hybrid"),
        lambda: _client(tmp_path, published.archive, "hybrid"),
        lambda: client.load(COUNTS, version=published.catalog_sha256, policy="hybrid"),
        lambda: cache.resolve(EntryKind.RAW, "a" * 64, 1, policy="hybrid"),
        lambda: cache.resolve_routed(EntryKind.RAW, "a" * 64, 1, policy="hybrid"),
        lambda: RawFiles(cache, policy="hybrid"),
        lambda: _request("hybrid"),
    ]
    for call in calls:
        with pytest.raises(PolicyNotSupported, match="refused rather than replaced"):
            call()
    assert recorded.reads == [] and recorded.stores == []
