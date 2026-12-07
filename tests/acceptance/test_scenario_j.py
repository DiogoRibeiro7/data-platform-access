"""Scenario J: a research project's raw data materialised through access, reproducibly.

A research project pins its raw inputs in registry file-list contracts and materialises them
into its workspace. Here it does so through :class:`~data_platform_access.raw.RawFiles` instead
of a checkout of the lab. The project is synthetic: two contracts of example datasets whose
files are pinned to a fake registry commit, one object named by both under different paths,
an empty file and a path that needs percent-encoding. No research repository's code, workflow
or data is used. The registry is played by an injected opener, and every test runs inside the
network guard with nothing allowed.

The steps: a first run downloads every object once from the registry; a second run into a fresh
workspace is served by the cache with no transport built; ``offline`` materialises the same
files from the cache alone; ``offline`` with an empty cache is ``NotInCache``; a tampered or
wrong-length file fails the run with nothing cached or published and nothing retried
elsewhere; and every URL the registry transport refuses (A2's ``STRICTER`` list) is refused
before any request, whatever the transport.

Last, the materialisations A2 froze from the Medium-Blog research repository's transport (which
files a project downloads from the registry, for workspaces and caches in several states) are
run through ``RawFiles.materialise``, which downloads the same files.
"""

from __future__ import annotations

import io
import json
from collections.abc import Callable, Iterator
from dataclasses import dataclass
from pathlib import Path
from urllib.parse import quote

import pytest
from support.network_guard import NetworkGuard, network_guard
from support.raw_transports import MIRROR_SETTINGS, Built, record_builds
from test_lab_compatibility_registry import COMMIT as STRICT_COMMIT
from test_lab_compatibility_registry import STRICTER
from test_medium_blog_compatibility_registry import (
    DOWNLOAD_CASES,
    FROZEN,
    PAYLOADS,
    FakeOpener,
    digest,
    registry_url,
)

from data_platform_access.cache import Cache, CacheConfig, EntryKind
from data_platform_access.errors import NotInCache, ResolutionError, VerificationFailed
from data_platform_access.policy import Policy
from data_platform_access.raw import RawFiles, RawTransportFactory
from data_platform_access.result import Retrieved
from data_platform_access.transports.registry import registry_downloads

GOLDEN = Path(__file__).resolve().parents[1] / "golden" / "scenario-j-v1.json"
COMMIT = "5ca1ab1e" * 5
"""The fake registry commit every file of the synthetic project is pinned to."""
POPULATION = b"region,year,population\nnorth,2024,1200\nsouth,2024,800\n"
REGIONS = b"region,name\nnorth,Example North\nsouth,Example South\n"
PRICES = b"region,year,index\nnorth,2024,101.5\nsouth,2024,99.0\n"
NOTES = b""
CONTRACTS: tuple[tuple[str, str, str, tuple[tuple[str, str, bytes], ...]], ...] = (
    # (file name, dataset, target, ((registry path below the dataset, local path, bytes), ...))
    (
        "population.json",
        "example-population",
        "data/population",
        (
            ("raw/population.csv", "population.csv", POPULATION),
            ("reference/regions.csv", "regions.csv", REGIONS),
        ),
    ),
    (
        "prices.json",
        "example-prices",
        "data/prices",
        (
            ("raw/prices.csv", "prices.csv", PRICES),
            # The same bytes as the other contract's regions, at another registry path.
            ("reference/regions.csv", "regions.csv", REGIONS),
            ("notes/données vides.txt", "notes/données vides.txt", NOTES),
        ),
    ),
)


@pytest.fixture(autouse=True)
def _offline() -> Iterator[NetworkGuard]:
    """The network guard allows nothing, and nothing tries to pass it."""
    with network_guard() as guard:
        yield guard
    assert guard.blocked == []


def _url(commit: str, dataset: str, path: str) -> str:
    return (
        f"https://raw.githubusercontent.com/DiogoRibeiro7/data/{commit}/"
        f"{quote(f'datasets/{dataset}/{path}', safe='/')}"
    )


def _document(
    dataset: str, commit: str, target: str, files: list[tuple[str, str, bytes, str]]
) -> bytes:
    """A canonical v1 registry file-list contract; files are (path, url-path, bytes, url)."""
    document = {
        "schema_version": 1,
        "dataset": dataset,
        "layer": "canonical",
        "repository": "DiogoRibeiro7/data",
        "commit": commit,
        "record": f"datasets/{dataset}/metadata.yaml",
        "target": target,
        "files": [
            {"path": path, "url": url, "sha256": digest(payload), "bytes": len(payload)}
            for path, _, payload, url in files
        ],
    }
    return (json.dumps(document, indent=2, ensure_ascii=False) + "\n").encode("utf-8")


@dataclass
class Project:
    """The synthetic research project: its contracts, and the registry's files by URL."""

    root: Path
    contracts: tuple[Path, ...]
    served: dict[str, bytes]
    """What the registry serves, by URL: each file's pinned bytes unless a test changes it."""
    order: list[str]
    """The URL of each distinct object, in the order a first run requests them."""
    workspaces: int = 0

    def workspace(self) -> Path:
        """A fresh, empty workspace."""
        self.workspaces += 1
        path = self.root / f"workspace-{self.workspaces}"
        path.mkdir()
        return path


@pytest.fixture
def project(tmp_path: Path) -> Project:
    root = tmp_path / "example-research"
    (root / "data_sources").mkdir(parents=True)
    contracts = []
    served: dict[str, bytes] = {}
    order: list[str] = []
    seen: set[bytes] = set()
    for name, dataset, target, files in CONTRACTS:
        entries = []
        for registry_path, local_path, payload in files:
            url = _url(COMMIT, dataset, registry_path)
            entries.append((local_path, registry_path, payload, url))
            served[url] = payload
            if payload not in seen:
                seen.add(payload)
                order.append(url)
        path = root / "data_sources" / name
        path.write_bytes(_document(dataset, COMMIT, target, entries))
        contracts.append(path)
    return Project(root, tuple(contracts), served, order)


@pytest.fixture
def built(monkeypatch: pytest.MonkeyPatch) -> Built:
    """Record every transport built; the mirror, if built, would serve A2's example payloads."""
    record = record_builds(monkeypatch)
    record.mirror_objects.update({digest(payload): payload for payload in PAYLOADS.values()})
    return record


def _cache(root: Path) -> Cache:
    return Cache(CacheConfig(raw_dir=root / "cache" / "raw", curated_dir=root / "cache" / "cur"))


def _files(root: Path) -> dict[str, bytes]:
    return {
        path.relative_to(root).as_posix(): path.read_bytes()
        for path in sorted(root.rglob("*"))
        if path.is_file()
    }


def _expected_workspace() -> dict[str, bytes]:
    return {
        f"{target}/{local}": payload
        for _, _, target, files in CONTRACTS
        for _, local, payload in files
    }


def _registry(opener: FakeOpener) -> RawTransportFactory:
    return RawTransportFactory.registry(opener=opener)


def _counts(report: dict[str, object]) -> dict[str, object]:
    names = ("unique_destinations", "workspace_reused", "cache_hits", "r2_downloads")
    return {name: report[name] for name in names}


def _first_run(project: Project, cache: Cache, opener: FakeOpener) -> Retrieved[dict[str, object]]:
    files = RawFiles(cache, transport=_registry(opener))
    return files.materialise(project.contracts, project.workspace())


# Step 1: a first run from an empty cache --------------------------------------------------------


def test_step_1_every_object_is_downloaded_once_from_the_registry(
    project: Project, built: Built
) -> None:
    cache = _cache(project.root)
    opener = FakeOpener(project.served)
    files = RawFiles(cache, transport=_registry(opener))
    workspace = project.workspace()
    result = files.materialise(project.contracts, workspace, policy="canonical")
    report = result.value
    assert _counts(report) == {
        "unique_destinations": 5,
        "workspace_reused": 0,
        "cache_hits": 1,
        "r2_downloads": 0,
    }
    # One request per distinct object, in order, each to its pinned URL, and the report agrees.
    assert [request["url"] for request in opener.requests] == project.order
    assert registry_downloads(report) == len(opener.requests) == 4
    assert {request["user_agent"] for request in opener.requests} == {"data-platform-access"}
    assert len(built.registry) == 1 and built.mirror == []
    assert _files(workspace) == _expected_workspace()
    # Every record is verified; the registry's are the downloads, and the rest are the cache.
    assert len(result.records) == report["unique_destinations"]
    assert all(record.verified and record.policy is Policy.CANONICAL for record in result.records)
    downloaded = [record for record in result.records if record.transport == "registry"]
    assert len(downloaded) == registry_downloads(report)
    assert all(not record.from_cache and record.provider_id == "github" for record in downloaded)
    assert [record.transport for record in result.records].count("cache") == 1
    assert cache.verify().ok and cache.usage().entries == 4


# Step 2: a fresh workspace from the populated cache ---------------------------------------------


def test_step_2_a_fresh_workspace_is_served_by_the_cache_with_no_transport_built(
    project: Project, built: Built
) -> None:
    cache = _cache(project.root)
    _first_run(project, cache, FakeOpener(project.served))
    opener = FakeOpener(project.served)
    built.registry.clear()
    workspace = project.workspace()
    result = RawFiles(cache, transport=_registry(opener)).materialise(project.contracts, workspace)
    assert _counts(result.value) == {
        "unique_destinations": 5,
        "workspace_reused": 0,
        "cache_hits": 5,
        "r2_downloads": 0,
    }
    assert registry_downloads(result.value) == 0
    assert opener.requests == [] and built.registry == [] and built.mirror == []
    assert all(record.from_cache and record.transport == "cache" for record in result.records)
    assert _files(workspace) == _expected_workspace()


# Step 3: offline, with sockets blocked ----------------------------------------------------------


@pytest.mark.parametrize("selected", [True, False], ids=["registry selected", "none selected"])
def test_step_3_offline_materialises_the_same_files_from_the_cache_alone(
    project: Project, built: Built, selected: bool, _offline: NetworkGuard
) -> None:
    cache = _cache(project.root)
    _first_run(project, cache, FakeOpener(project.served))
    built.registry.clear()
    opener = FakeOpener(project.served)
    files = RawFiles(cache, transport=_registry(opener) if selected else None, policy="offline")
    workspace = project.workspace()
    result = files.materialise(project.contracts, workspace)
    assert result.value["cache_hits"] == 5 and registry_downloads(result.value) == 0
    assert opener.requests == [] and built.registry == [] and built.mirror == []
    assert all(
        record.policy is Policy.OFFLINE and record.from_cache and record.provider_id == "local"
        for record in result.records
    )
    assert _files(workspace) == _expected_workspace()
    assert _offline.blocked == []


# Step 4: offline, with an empty cache -----------------------------------------------------------


def test_step_4_offline_with_an_empty_cache_is_not_in_cache(project: Project, built: Built) -> None:
    cache = _cache(project.root)
    opener = FakeOpener(project.served)
    files = RawFiles(cache, transport=_registry(opener), policy=Policy.OFFLINE)
    workspace = project.workspace()
    with pytest.raises(NotInCache) as raised:
        files.materialise(project.contracts, workspace)
    assert raised.value.policy == "offline"
    assert opener.requests == [] and built.registry == [] and built.mirror == []
    assert _files(workspace) == {} and _files(project.root / "cache") == {}


# Step 5: a tampered or wrong-length file --------------------------------------------------------


BAD: dict[str, Callable[[bytes], bytes]] = {
    "tampered": lambda payload: bytes([payload[0] ^ 1]) + payload[1:],
    "longer": lambda payload: payload + b"x,y\n",
    "shorter": lambda payload: payload[:-1],
    "empty": lambda payload: b"",
}
"""What the registry serves instead of an object: the same length with other bytes, or another
length."""


@pytest.mark.parametrize("change", sorted(BAD))
@pytest.mark.parametrize("bad", [POPULATION, REGIONS], ids=["first object", "later object"])
def test_step_5_a_bad_file_fails_the_run_and_nothing_is_cached_published_or_retried(
    project: Project, built: Built, change: str, bad: bytes
) -> None:
    cache = _cache(project.root)
    original = dict(project.served)
    url = next(url for url, payload in project.served.items() if payload == bad)
    project.served[url] = BAD[change](bad)
    opener = FakeOpener(project.served)
    workspace = project.workspace()
    with pytest.raises(VerificationFailed) as raised:
        RawFiles(cache, transport=_registry(opener)).materialise(project.contracts, workspace)
    assert raised.value.policy == "canonical"
    assert raised.value.locations[-1].startswith("registry https://raw.githubusercontent.com/")
    # The run stopped at the bad file: one request for it, none after it, nothing elsewhere.
    position = project.order.index(url)
    assert [request["url"] for request in opener.requests] == project.order[: position + 1]
    assert len(built.registry) == 1 and built.mirror == [] and built.mirror_keys == []
    # Nothing is published, and the bad file is not cached. Objects verified before it stay in
    # the cache, which holds verified bytes only; when it is the first, nothing is cached.
    assert _files(workspace) == {}
    cached = {Path(name).name for name in _files(cache.root(EntryKind.RAW))}
    assert cached == {digest(original[before]) for before in project.order[:position]}
    assert (cached == set()) is (position == 0)
    assert cache.verify().ok


# Step 6: URLs the registry transport refuses ----------------------------------------------------


@pytest.mark.parametrize("url", sorted(STRICTER))
@pytest.mark.parametrize("backend", ["registry", "mirror", "offline"])
def test_step_6_a_url_registry_location_refuses_is_refused_before_any_request(
    tmp_path: Path, built: Built, url: str, backend: str
) -> None:
    payload = PAYLOADS["alpha"]
    path = tmp_path / "contract.json"
    path.write_bytes(_document("example", STRICT_COMMIT, "data", [("a.csv", "", payload, url)]))
    cache = _cache(tmp_path)
    if backend == "offline":
        # Even with the object cached and no request possible, the contract is refused.
        cache.store(EntryKind.RAW, digest(payload), len(payload), io.BytesIO(payload))
    opener = FakeOpener({})
    transport = {
        "registry": _registry(opener),
        "mirror": RawTransportFactory.mirror(settings=MIRROR_SETTINGS),
        "offline": _registry(opener),
    }[backend]
    policy = Policy.OFFLINE if backend == "offline" else Policy.CANONICAL
    files = RawFiles(cache, transport=transport, policy=policy)
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    with pytest.raises(ResolutionError) as raised:
        files.materialise([path], workspace)
    message = str(raised.value)
    assert "Raw contract 1 ('contract.json'), file 1: its URL is not exactly" in message
    assert "refused, never normalised" in message
    # The error does not repeat the URL, any part of its commit, or its path.
    assert STRICT_COMMIT[1:] not in message and "a.csv" not in message
    assert opener.requests == [] and built.registry == [] and built.mirror == []
    assert _files(workspace) == {}


# The results, frozen ------------------------------------------------------------------------------


def test_the_results_of_steps_1_to_3_match_the_golden_file(project: Project, built: Built) -> None:
    cache = _cache(project.root)
    opener = FakeOpener(project.served)
    steps = [
        ("first run, canonical, empty cache", _first_run(project, cache, opener)),
        (
            "fresh workspace, canonical, populated cache",
            RawFiles(cache, transport=_registry(opener)).materialise(
                project.contracts, project.workspace()
            ),
        ),
        (
            "fresh workspace, offline",
            RawFiles(cache, policy="offline").materialise(project.contracts, project.workspace()),
        ),
    ]
    records = [
        {"step": step, "report": result.value, **result.describe()} for step, result in steps
    ]
    expected = (json.dumps(records, indent=2, ensure_ascii=False) + "\n").encode("utf-8")
    assert GOLDEN.read_bytes() == expected


# Medium-Blog's materialisations, frozen by A2 -----------------------------------------------------


@pytest.mark.parametrize("name", [case["name"] for case in DOWNLOAD_CASES])
def test_materialise_downloads_what_the_frozen_medium_blog_transport_downloads(
    tmp_path: Path, built: Built, name: str
) -> None:
    """The same report counts, ``registry_downloads`` and registry requests as A2 froze.

    A flat case puts every contract's files under one target, so destinations of different
    contracts can coincide; otherwise each dataset has its own target.
    """
    case = next(case for case in DOWNLOAD_CASES if case["name"] == name)
    frozen = FROZEN["downloads"][name]
    workspace = tmp_path / "project"
    workspace.mkdir()

    def target(dataset: str) -> str:
        return "data" if case["flat"] else f"data/{dataset}"

    paths = []
    served: dict[str, bytes] = {}
    for index, (dataset, commit, entries) in enumerate(case["contracts"]):
        files = []
        for path, payload_name in entries:
            url = registry_url(commit, dataset, path)
            served[url] = PAYLOADS[payload_name]
            files.append((path, path, PAYLOADS[payload_name], url))
        contract = tmp_path / f"contract-{index}.json"
        contract.write_bytes(_document(dataset, commit, target(dataset), files))
        paths.append(contract)
    payload_of = {
        (dataset, path): PAYLOADS[payload_name]
        for dataset, _, entries in case["contracts"]
        for path, payload_name in entries
    }
    for dataset, path in case["workspace"]:
        destination = workspace / target(dataset) / path
        destination.parent.mkdir(parents=True, exist_ok=True)
        destination.write_bytes(payload_of[(dataset, path)])
    cache = _cache(tmp_path)
    for payload_name in case["cache"]:
        payload = PAYLOADS[payload_name]
        cache.store(EntryKind.RAW, digest(payload), len(payload), io.BytesIO(payload))

    opener = FakeOpener(served)
    if case["backend"] == "registry":
        raw_files = RawFiles(cache, transport=_registry(opener))
    elif case["backend"] == "offline":
        raw_files = RawFiles(cache, transport=_registry(opener), policy="offline")
    else:
        assert case["backend"] == "r2"
        raw_files = RawFiles(cache, transport=RawTransportFactory.mirror(settings=MIRROR_SETTINGS))
    result = raw_files.materialise(paths, workspace)
    report = result.value

    assert _counts(report) == frozen["report"]
    assert registry_downloads(report) == frozen["registry_downloads"]
    requests = [
        (f"sha256/{digest(served[str(request['url'])])}", request["url"])
        for request in opener.requests
    ]
    assert requests == [tuple(request) for request in frozen["registry_requests"]]
    assert len(built.mirror_keys) == report["r2_downloads"]
    assert len(built.mirror) == (1 if built.mirror_keys else 0)
    assert len(built.registry) == (1 if requests else 0)
    mirrored = [record for record in result.records if record.transport == "mirror"]
    assert len(mirrored) == report["r2_downloads"]
    assert all(record.least_privilege is True for record in mirrored)
