"""The raw-file facade: every rule it enforces, one section each.

Policies and the explicit transport; no silent version substitution; the strict URL check of
every contract; limits before any fetch; no switch after a failure, with nothing partial
published; every byte verified; corrupt cache entries failing closed; atomic writes; the
retrieval metadata; the errors, which wrap the lower layers' with the cause kept; and a project
layout, which moves destinations only and refuses what it cannot place. Every test
runs inside the network guard with nothing allowed: the registry is played by A2's
``FakeOpener`` and the mirror by an in-memory S3 client behind the real ``S3BlobStore``.
"""

from __future__ import annotations

import dataclasses
import hashlib
import io
import json
import os
from collections.abc import Callable, Iterator, Sequence
from pathlib import Path, PurePosixPath
from typing import Any

import pytest
from data_platform_core.config.errors import ConfigurationError
from data_platform_lakehouse.raw.mirror import RawDataError
from support.network_guard import NetworkGuard, network_guard
from support.raw_transports import MIRROR_SETTINGS, Built, record_builds
from test_lab_compatibility_contracts import EXTRA_STRICTER
from test_lab_compatibility_registry import COMMIT as URL_COMMIT
from test_medium_blog_compatibility_registry import FakeOpener

from data_platform_access import raw as raw_module
from data_platform_access.cache import Cache, CacheConfig, EntryKind
from data_platform_access.contracts import raw as contracts_raw
from data_platform_access.errors import (
    AccessError,
    NotInCache,
    PolicyNotSupported,
    PolicyRefused,
    ResolutionError,
    VerificationFailed,
)
from data_platform_access.policy import Policy
from data_platform_access.raw import ProjectLayout, RawFiles, RawTransportFactory
from data_platform_access.result import Retrieved
from data_platform_access.transports.registry import (
    RegistryRefused,
    RegistryUnavailable,
    RegistryVerificationError,
    registry_downloads,
)

COMMIT = "c0ffee00" * 5
"""An example registry commit."""
DATASET = "example"
ALPHA = b"year,value\n2024,1\n"
BETA = b"year,value\n2025,2\n2026,3\n"
GAMMA = b"id,name\n1,example\n"
UNSUPPORTED = (Policy.PREFERRED, Policy.REMOTE, Policy.HYBRID)
"""Policies raw reads refuse; ``local`` reads as ``canonical`` (A10b)."""


def _sha(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def _url(path: str, *, commit: str = COMMIT, dataset: str = DATASET) -> str:
    return (
        f"https://raw.githubusercontent.com/DiogoRibeiro7/data/{commit}/datasets/{dataset}/{path}"
    )


@pytest.fixture(autouse=True)
def _offline() -> Iterator[NetworkGuard]:
    """Nothing may reach the network, and nothing tries."""
    with network_guard() as guard:
        yield guard
    assert guard.blocked == []


@pytest.fixture
def built(monkeypatch: pytest.MonkeyPatch) -> Built:
    record = record_builds(monkeypatch)
    record.mirror_objects.update({_sha(item): item for item in (ALPHA, BETA, GAMMA)})
    return record


@pytest.fixture
def cache(tmp_path: Path) -> Cache:
    return Cache(CacheConfig(raw_dir=tmp_path / "cache" / "raw", curated_dir=tmp_path / "cur"))


@pytest.fixture
def workspace(tmp_path: Path) -> Path:
    path = tmp_path / "workspace"
    path.mkdir()
    return path


def _contract(
    path: Path,
    files: Sequence[tuple[str, bytes]],
    *,
    target: str = "data",
    url: Callable[[str], str] = _url,
    commit: str = COMMIT,
) -> Path:
    """Write a canonical contract of ``files`` (registry path below the dataset, bytes)."""
    document = {
        "schema_version": 1,
        "dataset": DATASET,
        "layer": "canonical",
        "repository": "DiogoRibeiro7/data",
        "commit": commit,
        "record": f"datasets/{DATASET}/metadata.yaml",
        "target": target,
        "files": [
            {"path": name, "url": url(name), "sha256": _sha(payload), "bytes": len(payload)}
            for name, payload in files
        ],
    }
    path.write_bytes(json.dumps(document).encode("utf-8"))
    return path


def _served(files: Sequence[tuple[str, bytes]]) -> dict[str, bytes]:
    return {_url(name): payload for name, payload in files}


def _store(cache: Cache, payload: bytes) -> Path:
    return cache.store(EntryKind.RAW, _sha(payload), len(payload), io.BytesIO(payload))


def _files(root: Path) -> dict[str, bytes]:
    if not root.exists():
        return {}
    return {
        path.relative_to(root).as_posix(): path.read_bytes()
        for path in sorted(root.rglob("*"))
        if path.is_file()
    }


def _urls(opener: FakeOpener) -> list[str]:
    return [str(request["url"]) for request in opener.requests]


THREE = [("a.csv", ALPHA), ("b.csv", BETA), ("c.csv", GAMMA)]


# Policies and the explicit transport ------------------------------------------------------------


@pytest.mark.parametrize("policy", UNSUPPORTED)
def test_an_unsupported_policy_is_refused_before_anything_is_read(
    tmp_path: Path, cache: Cache, workspace: Path, built: Built, policy: Policy
) -> None:
    _store(cache, ALPHA)
    contract = _contract(tmp_path / "c.json", [("a.csv", ALPHA)])
    with pytest.raises(PolicyNotSupported):
        RawFiles(cache, policy=policy)
    files = RawFiles(cache, transport=RawTransportFactory.mirror(settings=MIRROR_SETTINGS))
    with pytest.raises(PolicyNotSupported) as raised:
        files.resolve(_sha(ALPHA), len(ALPHA), policy=policy)
    assert raised.value.policy == policy.value
    with pytest.raises(PolicyNotSupported):
        files.materialise([contract], workspace, policy=policy.value)
    assert cache.stats.hits == 0 and built.mirror == [] and _files(workspace) == {}


@pytest.mark.parametrize("policy", ["Offline", "OFFLINE", " canonical", "latest"])
def test_a_policy_name_that_is_not_exact_is_refused(cache: Cache, policy: str) -> None:
    with pytest.raises(PolicyRefused):
        RawFiles(cache, policy=policy)
    with pytest.raises(PolicyRefused):
        RawFiles(cache).resolve(_sha(ALPHA), len(ALPHA), policy=policy)


def test_there_is_no_default_transport_and_a_miss_is_not_fetched(
    tmp_path: Path, cache: Cache, workspace: Path, built: Built
) -> None:
    files = RawFiles(cache)
    assert files.transport is None and files.policy is Policy.CANONICAL
    with pytest.raises(NotInCache):
        files.resolve(_sha(ALPHA), len(ALPHA))
    with pytest.raises(NotInCache):
        files.materialise([_contract(tmp_path / "c.json", THREE)], workspace)
    assert built.registry == [] and built.mirror == [] and _files(workspace) == {}


@pytest.mark.parametrize("backend", ["registry", "mirror"])
def test_offline_never_builds_the_selected_transport(
    tmp_path: Path, cache: Cache, workspace: Path, built: Built, backend: str
) -> None:
    transport = (
        RawTransportFactory.registry(opener=FakeOpener(_served(THREE)))
        if backend == "registry"
        else RawTransportFactory.mirror(settings=MIRROR_SETTINGS)
    )
    files = RawFiles(cache, transport=transport, policy="offline")
    with pytest.raises(NotInCache) as raised:
        files.resolve(_sha(ALPHA), len(ALPHA))
    assert raised.value.locations == (cache.location(EntryKind.RAW),)
    with pytest.raises(NotInCache):
        files.materialise([_contract(tmp_path / "c.json", THREE)], workspace)
    assert built.registry == [] and built.mirror == [] and built.mirror_keys == []
    # A call may name the other supported policy: then the transport is built, once, on a miss.
    contract = _contract(tmp_path / "c.json", THREE)
    files.materialise([contract], workspace, policy="canonical")
    assert len(built.registry) + len(built.mirror) == 1 and files.policy is Policy.OFFLINE


def test_canonical_builds_one_transport_per_call_and_only_on_a_miss(
    tmp_path: Path, cache: Cache, workspace: Path, built: Built
) -> None:
    opener = FakeOpener(_served(THREE))
    files = RawFiles(cache, transport=RawTransportFactory.registry(opener=opener))
    contract = _contract(tmp_path / "c.json", THREE)
    files.materialise([contract], workspace)
    assert len(built.registry) == 1 and len(opener.requests) == 3
    # Everything cached: no transport is built at all.
    again = tmp_path / "again"
    again.mkdir()
    files.materialise([contract], again)
    assert len(built.registry) == 1 and len(opener.requests) == 3
    # The mirror, for objects resolved one by one: built on the miss only.
    mirror = RawFiles(cache, transport=RawTransportFactory.mirror(settings=MIRROR_SETTINGS))
    mirror.resolve(_sha(ALPHA), len(ALPHA))
    assert built.mirror == []
    cache.invalidate(_sha(ALPHA))
    mirror.resolve(_sha(ALPHA), len(ALPHA))
    assert len(built.mirror) == 1 and built.mirror_keys == [f"sha256/{_sha(ALPHA)}"]


def test_the_arguments_are_checked(tmp_path: Path, cache: Cache, workspace: Path) -> None:
    with pytest.raises(TypeError):
        RawFiles(tmp_path)  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        RawFiles(cache, transport=lambda files: None)  # type: ignore[arg-type]
    files = RawFiles(cache)
    with pytest.raises(TypeError):
        files.materialise(str(tmp_path / "c.json"), workspace)  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        files.materialise([1], workspace)  # type: ignore[list-item]
    with pytest.raises(ResolutionError, match="at least one raw contract"):
        files.materialise([], workspace)
    with pytest.raises(ValueError):
        RawTransportFactory(name="upstream", build=print, provider_id="x", least_privilege=None)  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        RawTransportFactory(name="mirror", build=None, provider_id="x", least_privilege=True)  # type: ignore[arg-type]


def test_paths_may_be_strings(tmp_path: Path, cache: Cache, workspace: Path) -> None:
    _store(cache, ALPHA)
    contract = _contract(tmp_path / "c.json", [("a.csv", ALPHA)])
    result = RawFiles(cache, policy="offline").materialise([str(contract)], str(workspace))  # type: ignore[list-item,arg-type]
    assert result.value["cache_hits"] == 1


# No silent version substitution -----------------------------------------------------------------


@pytest.mark.parametrize("version", ["latest", "main", _sha(ALPHA)[:12], _sha(ALPHA).upper(), ""])
def test_a_raw_object_is_named_by_its_full_sha256(cache: Cache, built: Built, version: str) -> None:
    files = RawFiles(cache, transport=RawTransportFactory.mirror(settings=MIRROR_SETTINGS))
    with pytest.raises(ResolutionError, match="full lowercase SHA-256"):
        files.resolve(version, len(ALPHA))
    assert built.mirror == []


@pytest.mark.parametrize(
    ("field", "value"),
    [("commit", "main"), ("commit", COMMIT[:7]), ("commit", "latest")],
)
def test_a_contract_pins_a_full_registry_commit(
    tmp_path: Path, cache: Cache, workspace: Path, built: Built, field: str, value: str
) -> None:
    path = _contract(tmp_path / "c.json", [("a.csv", ALPHA)])
    document = json.loads(path.read_bytes())
    document[field] = value
    path.write_bytes(json.dumps(document).encode("utf-8"))
    files = RawFiles(cache, transport=RawTransportFactory.registry(opener=FakeOpener({})))
    with pytest.raises(ResolutionError) as raised:
        files.materialise([path], workspace)
    assert isinstance(raised.value.__cause__, RawDataError)
    assert built.registry == []


def test_the_object_returned_is_the_pinned_one(cache: Cache, built: Built) -> None:
    files = RawFiles(cache, transport=RawTransportFactory.mirror(settings=MIRROR_SETTINGS))
    result = files.resolve(_sha(BETA), len(BETA))
    assert result.value == cache.path(EntryKind.RAW, _sha(BETA))
    assert result.value.read_bytes() == BETA
    (record,) = result.records
    assert record.artifact_sha256 == _sha(BETA) and record.size_bytes == len(BETA)


# Every contract's URLs are checked again, strictly ----------------------------------------------


@pytest.mark.parametrize("url", EXTRA_STRICTER)
@pytest.mark.parametrize("policy", ["canonical", "offline"])
def test_a_url_the_registry_transport_refuses_fails_the_batch_before_any_request(
    tmp_path: Path, cache: Cache, workspace: Path, built: Built, url: str, policy: str
) -> None:
    payload = b"year,value\n"
    good = _contract(tmp_path / "good.json", [("a.csv", ALPHA)])
    bad = _contract(
        tmp_path / "bad.json",
        [("raw/values.csv", payload)],
        url=lambda name: url,
        commit=URL_COMMIT,
    )
    _store(cache, ALPHA)
    _store(cache, payload)
    opener = FakeOpener({})
    files = RawFiles(cache, transport=RawTransportFactory.registry(opener=opener), policy=policy)
    with pytest.raises(ResolutionError) as raised:
        files.materialise([good, bad], workspace)
    assert str(raised.value).startswith("Raw contract 2 ('bad.json'), file 1: its URL is not")
    assert isinstance(raised.value.__cause__, RegistryRefused)
    assert URL_COMMIT not in str(raised.value) and "values" not in str(raised.value)
    assert opener.requests == [] and built.registry == [] and _files(workspace) == {}


@pytest.mark.parametrize("change", ["commit", "path"])
def test_a_url_that_disagrees_with_the_parsed_contract_is_refused(
    tmp_path: Path,
    cache: Cache,
    workspace: Path,
    built: Built,
    monkeypatch: pytest.MonkeyPatch,
    change: str,
) -> None:
    """Defence in depth: the strict reading must name what ``contracts.raw`` read."""
    read = contracts_raw.read_raw_contract

    def disagreeing(path: Path) -> contracts_raw.RawContract:
        contract = read(path)
        if change == "commit":
            return dataclasses.replace(contract, commit="d" * 40)
        (item,) = contract.files
        other = dataclasses.replace(item, source_path=PurePosixPath("datasets/example/b.csv"))
        return dataclasses.replace(contract, files=(other,))

    monkeypatch.setattr(raw_module, "read_raw_contract", disagreeing)
    opener = FakeOpener(_served(THREE))
    files = RawFiles(cache, transport=RawTransportFactory.registry(opener=opener))
    with pytest.raises(ResolutionError, match="names another commit or registry path"):
        files.materialise([_contract(tmp_path / "c.json", [("a.csv", ALPHA)])], workspace)
    assert opener.requests == [] and built.registry == []


def test_a_contract_that_changes_while_it_is_read_is_refused(
    tmp_path: Path, cache: Cache, workspace: Path, built: Built, monkeypatch: pytest.MonkeyPatch
) -> None:
    read = contracts_raw.read_raw_contract

    def then_changed(path: Path) -> contracts_raw.RawContract:
        contract = read(path)
        path.write_bytes(path.read_bytes() + b" ")
        return contract

    monkeypatch.setattr(raw_module, "read_raw_contract", then_changed)
    opener = FakeOpener(_served(THREE))
    files = RawFiles(cache, transport=RawTransportFactory.registry(opener=opener))
    with pytest.raises(ResolutionError, match="changed while it was read"):
        files.materialise([_contract(tmp_path / "c.json", THREE)], workspace)
    assert opener.requests == [] and built.registry == []


def test_every_url_is_requested_in_its_canonical_form(
    tmp_path: Path, cache: Cache, workspace: Path, built: Built
) -> None:
    """A URL percent-encoded differently but accepted by both checks reads the same file."""
    payload = b"x\n"
    contract = _contract(
        tmp_path / "c.json", [("café 1.csv", payload)], url=lambda name: _url("caf%c3%a9%201.csv")
    )
    canonical = _url("caf%C3%A9%201.csv")
    opener = FakeOpener({canonical: payload})
    files = RawFiles(cache, transport=RawTransportFactory.registry(opener=opener))
    result = files.materialise([contract], workspace)
    assert _urls(opener) == [canonical]
    assert (workspace / "data" / "café 1.csv").read_bytes() == payload
    assert registry_downloads(result.value) == 1


# Limits are checked before any fetch ------------------------------------------------------------


def test_an_object_over_the_raw_limit_is_refused_before_any_request(
    tmp_path: Path, workspace: Path, built: Built
) -> None:
    cache = Cache(
        CacheConfig(raw_dir=tmp_path / "raw", curated_dir=tmp_path / "cur", max_raw_bytes=20)
    )
    opener = FakeOpener(_served(THREE))
    files = RawFiles(cache, transport=RawTransportFactory.registry(opener=opener))
    with pytest.raises(PolicyRefused, match="over the cache's 20-byte limit") as raised:
        files.materialise([_contract(tmp_path / "c.json", THREE)], workspace)
    assert raised.value.policy == "canonical"
    assert opener.requests == [] and built.registry == [] and _files(workspace) == {}
    mirror = RawFiles(cache, transport=RawTransportFactory.mirror(settings=MIRROR_SETTINGS))
    with pytest.raises(PolicyRefused):
        mirror.resolve(_sha(BETA), len(BETA))
    assert built.mirror == []


def test_a_batch_over_the_total_budget_is_refused_before_any_request(
    tmp_path: Path, workspace: Path, built: Built
) -> None:
    # Each object fits the budget on its own; together they do not.
    budget = len(ALPHA) + len(BETA) + len(GAMMA) - 1
    cache = Cache(
        CacheConfig(raw_dir=tmp_path / "raw", curated_dir=tmp_path / "cur", max_total_bytes=budget)
    )
    opener = FakeOpener(_served(THREE))
    files = RawFiles(cache, transport=RawTransportFactory.registry(opener=opener))
    with pytest.raises(PolicyRefused, match=r"over its \d+-byte budget; nothing was fetched"):
        files.materialise([_contract(tmp_path / "c.json", THREE)], workspace)
    assert opener.requests == [] and built.registry == [] and _files(tmp_path / "raw") == {}


def test_cached_objects_do_not_count_against_the_budget(
    tmp_path: Path, workspace: Path, built: Built
) -> None:
    budget = len(ALPHA) + len(BETA) + len(GAMMA)
    cache = Cache(
        CacheConfig(raw_dir=tmp_path / "raw", curated_dir=tmp_path / "cur", max_total_bytes=budget)
    )
    _store(cache, ALPHA)
    opener = FakeOpener(_served(THREE))
    files = RawFiles(cache, transport=RawTransportFactory.registry(opener=opener))
    result = files.materialise([_contract(tmp_path / "c.json", THREE)], workspace)
    assert result.value["cache_hits"] == 1 and _urls(opener) == [_url("b.csv"), _url("c.csv")]


# No switch after a failure, and nothing partial published -------------------------------------


@pytest.mark.parametrize("outcome", ["404", "403", "301", "reset"])
def test_a_failed_read_stops_the_batch_and_nothing_else_is_tried(
    tmp_path: Path, cache: Cache, workspace: Path, built: Built, outcome: str
) -> None:
    attempts = 4 if outcome == "reset" else 1
    opener = FakeOpener(_served(THREE), ["ok", *[outcome] * attempts, "ok"])
    factory = RawTransportFactory.registry(opener=opener, sleep=lambda seconds: None)
    files = RawFiles(cache, transport=factory)
    with pytest.raises(ResolutionError) as raised:
        files.materialise([_contract(tmp_path / "c.json", THREE)], workspace)
    assert isinstance(raised.value.__cause__, RegistryUnavailable)
    assert "no other location is tried" in str(raised.value)
    # The second object failed at its one URL; the third was never requested, nothing else was
    # built, and nothing was published, although the first object was verified and cached.
    assert _urls(opener) == [_url("a.csv"), *[_url("b.csv")] * attempts]
    assert len(built.registry) == 1 and built.mirror == []
    assert _files(workspace) == {}
    assert set(_files(cache.root(EntryKind.RAW))) == {f"sha256/{_sha(ALPHA)}"}


def test_a_missing_mirror_object_stops_the_batch(
    tmp_path: Path, cache: Cache, workspace: Path, built: Built
) -> None:
    del built.mirror_objects[_sha(BETA)]
    files = RawFiles(cache, transport=RawTransportFactory.mirror(settings=MIRROR_SETTINGS))
    with pytest.raises(ResolutionError) as raised:
        files.materialise([_contract(tmp_path / "c.json", THREE)], workspace)
    assert isinstance(raised.value.__cause__, FileNotFoundError)
    assert built.mirror_keys == [f"sha256/{_sha(ALPHA)}", f"sha256/{_sha(BETA)}"]
    assert len(built.mirror) == 1 and built.registry == [] and _files(workspace) == {}


def test_the_mirror_is_read_with_its_read_only_role_and_never_legacy_credentials(
    tmp_path: Path, cache: Cache, workspace: Path, built: Built
) -> None:
    files = RawFiles(cache, transport=RawTransportFactory.mirror(settings=MIRROR_SETTINGS))
    files.resolve(_sha(ALPHA), len(ALPHA))
    (arguments,) = built.mirror
    assert arguments["bucket"] == "example-mirror" and arguments["key_prefix"] == ""
    assert arguments["access_key_id"] == MIRROR_SETTINGS["DPL_MIRROR_ACCESS_KEY_ID"]
    legacy = {key: value for key, value in MIRROR_SETTINGS.items() if "ACCESS_KEY" not in key} | {
        "AWS_ACCESS_KEY_ID": "3" * 32,
        "AWS_SECRET_ACCESS_KEY": "4" * 64,
    }
    files = RawFiles(cache, transport=RawTransportFactory.mirror(settings=legacy))
    with pytest.raises(ResolutionError) as raised:
        files.resolve(_sha(BETA), len(BETA))
    assert isinstance(raised.value.__cause__, ConfigurationError)
    assert "3" * 32 not in str(raised.value) and "4" * 64 not in str(raised.value)
    assert len(built.mirror) == 1


def test_an_unusable_mirror_configuration_fails_on_the_miss_with_nothing_built(
    tmp_path: Path, cache: Cache, workspace: Path, built: Built
) -> None:
    files = RawFiles(cache, transport=RawTransportFactory.mirror(settings={}))
    with pytest.raises(ResolutionError, match=r"\(ConfigurationError\); no other location"):
        files.materialise([_contract(tmp_path / "c.json", THREE)], workspace)
    assert built.mirror == [] and built.registry == [] and _files(workspace) == {}


def test_the_registry_cannot_resolve_a_bare_sha256_and_builds_nothing(
    cache: Cache, built: Built
) -> None:
    opener = FakeOpener({})
    files = RawFiles(cache, transport=RawTransportFactory.registry(opener=opener))
    with pytest.raises(ResolutionError, match="a SHA-256 alone names none") as raised:
        files.resolve(_sha(ALPHA), len(ALPHA))
    assert raised.value.locations[-1].startswith("registry https://raw.githubusercontent.com/")
    assert built.registry == [] and opener.requests == []
    # A cached object is still read.
    _store(cache, ALPHA)
    assert files.resolve(_sha(ALPHA), len(ALPHA)).records[0].transport == "cache"


# Every byte is verified -------------------------------------------------------------------------


@pytest.mark.parametrize(
    "served",
    [bytes([ALPHA[0] ^ 1]) + ALPHA[1:], ALPHA + b"2025,2\n", ALPHA[:-1]],
    ids=["tampered", "longer", "shorter"],
)
def test_bytes_the_registry_serves_are_verified_and_never_cached(
    tmp_path: Path, cache: Cache, workspace: Path, built: Built, served: bytes
) -> None:
    opener = FakeOpener({**_served(THREE), _url("a.csv"): served})
    files = RawFiles(cache, transport=RawTransportFactory.registry(opener=opener))
    with pytest.raises(VerificationFailed) as raised:
        files.materialise([_contract(tmp_path / "c.json", THREE)], workspace)
    assert isinstance(raised.value.__cause__, RegistryVerificationError)
    assert _urls(opener) == [_url("a.csv")]
    assert _files(cache.root(EntryKind.RAW)) == {} and _files(workspace) == {}


@pytest.mark.parametrize("change", ["tampered", "announced length"])
def test_bytes_the_mirror_serves_are_verified_and_never_cached(
    tmp_path: Path, cache: Cache, workspace: Path, built: Built, change: str
) -> None:
    if change == "tampered":
        built.mirror_objects[_sha(ALPHA)] = bytes([ALPHA[0] ^ 1]) + ALPHA[1:]
    else:
        built.mirror_lengths[_sha(ALPHA)] = len(ALPHA) + 1
    files = RawFiles(cache, transport=RawTransportFactory.mirror(settings=MIRROR_SETTINGS))
    with pytest.raises(VerificationFailed):
        files.materialise([_contract(tmp_path / "c.json", THREE)], workspace)
    assert built.mirror_keys == [f"sha256/{_sha(ALPHA)}"]
    assert _files(cache.root(EntryKind.RAW)) == {} and _files(workspace) == {}


def test_an_existing_workspace_file_is_verified_and_reused_never_trusted(
    tmp_path: Path, cache: Cache, workspace: Path, built: Built
) -> None:
    contract = _contract(tmp_path / "c.json", THREE)
    (workspace / "data").mkdir()
    (workspace / "data" / "a.csv").write_bytes(ALPHA)
    opener = FakeOpener(_served(THREE))
    files = RawFiles(cache, transport=RawTransportFactory.registry(opener=opener))
    result = files.materialise([contract], workspace)
    assert result.value["workspace_reused"] == 1 and registry_downloads(result.value) == 2
    assert _urls(opener) == [_url("b.csv"), _url("c.csv")]
    reused = result.records[0]
    assert (reused.transport, reused.from_cache, reused.provider_id) == ("cache", True, "workspace")
    # The same destination with other bytes of the pinned length fails before any request.
    other = tmp_path / "other"
    (other / "data").mkdir(parents=True)
    (other / "data" / "c.csv").write_bytes(bytes([GAMMA[0] ^ 1]) + GAMMA[1:])
    opener = FakeOpener(_served(THREE))
    files = RawFiles(cache, transport=RawTransportFactory.registry(opener=opener))
    with pytest.raises(ResolutionError, match="refused before any request") as raised:
        files.materialise([contract], other)
    assert isinstance(raised.value.__cause__, RawDataError)
    assert opener.requests == [] and set(_files(other)) == {"data/c.csv"}


# A corrupt cache entry fails closed -------------------------------------------------------------


def test_a_corrupt_cache_entry_fails_closed_before_any_request_and_stays(
    tmp_path: Path, cache: Cache, workspace: Path, built: Built
) -> None:
    entry = _store(cache, GAMMA)
    entry.write_bytes(b"corrupt")
    opener = FakeOpener(_served(THREE))
    files = RawFiles(cache, transport=RawTransportFactory.registry(opener=opener))
    with pytest.raises(VerificationFailed, match="left in place"):
        files.materialise([_contract(tmp_path / "c.json", THREE)], workspace)
    # Checked before the other objects were requested; not deleted, fetched again or replaced.
    assert opener.requests == [] and built.registry == []
    assert entry.read_bytes() == b"corrupt" and _files(workspace) == {}
    mirror = RawFiles(cache, transport=RawTransportFactory.mirror(settings=MIRROR_SETTINGS))
    with pytest.raises(VerificationFailed):
        mirror.resolve(_sha(GAMMA), len(GAMMA))
    assert built.mirror == [] and entry.read_bytes() == b"corrupt"
    # Only an explicit invalidation removes it; then it is fetched again.
    assert cache.invalidate(_sha(GAMMA))
    assert mirror.resolve(_sha(GAMMA), len(GAMMA)).value.read_bytes() == GAMMA


# Writes are atomic --------------------------------------------------------------------------------


def test_published_files_are_independent_verified_copies_with_no_temporary_file_left(
    tmp_path: Path, cache: Cache, workspace: Path, built: Built
) -> None:
    opener = FakeOpener(_served(THREE))
    files = RawFiles(cache, transport=RawTransportFactory.registry(opener=opener))
    files.materialise([_contract(tmp_path / "c.json", THREE)], workspace)
    assert _files(workspace) == {"data/a.csv": ALPHA, "data/b.csv": BETA, "data/c.csv": GAMMA}
    assert set(_files(cache.root(EntryKind.RAW))) == {
        f"sha256/{_sha(payload)}" for _, payload in THREE
    }
    for name, payload in THREE:
        assert not os.path.samefile(
            workspace / "data" / name, cache.path(EntryKind.RAW, _sha(payload))
        )
    assert cache.usage().temporary_files == 0 and cache.verify().ok


def test_destinations_inside_the_cache_are_refused_before_any_request(
    tmp_path: Path, built: Built
) -> None:
    cache = Cache(CacheConfig(raw_dir=tmp_path / "data", curated_dir=tmp_path / "cur"))
    opener = FakeOpener(_served(THREE))
    files = RawFiles(cache, transport=RawTransportFactory.registry(opener=opener))
    with pytest.raises(ResolutionError, match="refused before any request"):
        files.materialise([_contract(tmp_path / "c.json", THREE)], tmp_path)
    assert opener.requests == []


# The retrieval metadata ---------------------------------------------------------------------------


def test_each_retrieval_records_its_transport_and_that_it_was_verified(
    tmp_path: Path, cache: Cache, workspace: Path, built: Built
) -> None:
    mirror = RawFiles(cache, transport=RawTransportFactory.mirror(settings=MIRROR_SETTINGS))
    fetched = mirror.resolve(_sha(ALPHA), len(ALPHA))
    cached = mirror.resolve(_sha(ALPHA), len(ALPHA))
    offline = mirror.resolve(_sha(ALPHA), len(ALPHA), policy=Policy.OFFLINE)
    assert [result.describe()["metadata"] for result in (fetched, cached, offline)] == [
        _record(ALPHA, "canonical", "cloudflare-r2", "mirror", True),
        _record(ALPHA, "canonical", "local", "cache", None),
        _record(ALPHA, "offline", "local", "cache", None),
    ]
    files = RawFiles(cache, transport=RawTransportFactory.mirror(settings=MIRROR_SETTINGS))
    result = files.materialise([_contract(tmp_path / "c.json", THREE)], workspace)
    assert [item["transport"] for item in _report_files(result)] == ["cache", "r2", "r2"]
    assert result.value["r2_downloads"] == 2 and registry_downloads(result.value) == 0
    assert [record.transport for record in result.records] == ["cache", "mirror", "mirror"]
    assert all(record.dataset_id == DATASET for record in result.records)


def _record(
    payload: bytes, policy: str, provider: str, transport: str, least: bool | None
) -> dict[str, object]:
    return {
        "schema_version": 1,
        "dataset_id": None,
        "catalog_sha256": None,
        "artifact_sha256": _sha(payload),
        "size_bytes": len(payload),
        "policy": policy,
        "provider_id": provider,
        "role": "canonical",
        "transport": transport,
        "from_cache": transport == "cache",
        "verified": True,
        "least_privilege": least,
    }


def _report_files(result: Retrieved[dict[str, object]]) -> list[dict[str, Any]]:
    contracts: list[dict[str, Any]] = result.value["contracts"]  # type: ignore[assignment]
    return [item for contract in contracts for item in contract["files"]]


def test_one_record_per_destination_and_the_registry_downloads_agree(
    tmp_path: Path, cache: Cache, workspace: Path, built: Built
) -> None:
    a = _contract(tmp_path / "a.json", [("a.csv", ALPHA), ("b.csv", BETA)])
    # One destination named again, and the same bytes at another destination.
    b = _contract(tmp_path / "b.json", [("a.csv", ALPHA), ("copy.csv", ALPHA)])
    opener = FakeOpener(_served([("a.csv", ALPHA), ("b.csv", BETA), ("copy.csv", ALPHA)]))
    files = RawFiles(cache, transport=RawTransportFactory.registry(opener=opener))
    result = files.materialise([a, b], workspace)
    assert result.value["unique_destinations"] == 3 == len(result.records)
    assert [record.transport for record in result.records] == ["registry", "registry", "cache"]
    assert registry_downloads(result.value) == len(opener.requests) == 2
    assert [item["transport"] for item in _report_files(result)] == [
        "registry",
        "registry",
        "registry",
        "cache",
    ]


# Errors wrap the lower layers' and are sanitised ------------------------------------------------


def test_contract_errors_are_wrapped_with_their_cause(
    tmp_path: Path, cache: Cache, workspace: Path, built: Built
) -> None:
    files = RawFiles(cache, transport=RawTransportFactory.registry(opener=FakeOpener({})))
    not_json = tmp_path / "not-json.json"
    not_json.write_bytes(b"{not json")
    undecodable = _contract(
        tmp_path / "undecodable.json", [("a.csv", ALPHA)], url=lambda name: _url("%ff.csv")
    )
    missing = tmp_path / "missing.json"
    cases: list[tuple[Path, type[BaseException]]] = [
        (not_json, RawDataError),
        (undecodable, UnicodeDecodeError),
        (missing, FileNotFoundError),
    ]
    for path, cause in cases:
        with pytest.raises(ResolutionError) as raised:
            files.materialise([path], workspace)
        assert type(raised.value.__cause__) is cause, path
        assert str(raised.value).startswith(f"Raw contract 1 ({path.name!r}) was refused")
        assert f"({cause.__name__})" in str(raised.value)
    assert built.registry == []


def test_a_workspace_that_does_not_exist_is_refused_before_any_request(
    tmp_path: Path, cache: Cache, built: Built
) -> None:
    opener = FakeOpener(_served(THREE))
    files = RawFiles(cache, transport=RawTransportFactory.registry(opener=opener))
    with pytest.raises(ResolutionError, match="refused before any request") as raised:
        files.materialise([_contract(tmp_path / "c.json", THREE)], tmp_path / "absent")
    assert isinstance(raised.value.__cause__, RawDataError)
    assert raised.value.locations[0] == f"workspace {tmp_path / 'absent'}"
    assert opener.requests == []


def test_errors_never_show_a_credential_or_a_query_string(
    tmp_path: Path, cache: Cache, workspace: Path, built: Built
) -> None:
    token = "fake-token-value"
    path = _contract(
        tmp_path / f"token={token}.json",
        [("a.csv", ALPHA)],
        url=lambda name: _url(f"a.csv?token={token}"),
    )
    files = RawFiles(cache, transport=RawTransportFactory.registry(opener=FakeOpener({})))
    with pytest.raises(AccessError) as raised:
        files.materialise([path], workspace)
    assert token not in str(raised.value)
    assert isinstance(raised.value, ValueError)


# A project layout ---------------------------------------------------------------------------------


OTHER = "other-example"
"""A second example dataset."""
STUDY = "example-study"
"""The example project whose layout the files are placed in."""


def _placed(
    path: Path,
    files: Sequence[tuple[str, bytes]],
    *,
    dataset: str = DATASET,
    target: str = "elsewhere/data",
    commit: str = COMMIT,
    alias: Callable[[str], str] = lambda name: name,
) -> Path:
    """Write a contract of ``files`` (registry path below ``dataset``, bytes).

    Each file's local path is its registry path, as a project layout requires, unless ``alias``
    gives it another.
    """
    document = {
        "schema_version": 1,
        "dataset": dataset,
        "layer": "canonical",
        "repository": "DiogoRibeiro7/data",
        "commit": commit,
        "record": f"datasets/{dataset}/metadata.yaml",
        "target": target,
        "files": [
            {
                "path": alias(name),
                "url": _url(name, commit=commit, dataset=dataset),
                "sha256": _sha(payload),
                "bytes": len(payload),
            }
            for name, payload in files
        ],
    }
    path.write_bytes(json.dumps(document).encode("utf-8"))
    return path


def _placed_served(
    files: Sequence[tuple[str, bytes]], *, dataset: str = DATASET, commit: str = COMMIT
) -> dict[str, bytes]:
    return {_url(name, commit=commit, dataset=dataset): payload for name, payload in files}


def _tree(root: Path) -> dict[str, bytes | None]:
    """Every file and directory below ``root``: a file's bytes, ``None`` for a directory."""
    return {
        path.relative_to(root).as_posix(): path.read_bytes() if path.is_file() else None
        for path in sorted(root.rglob("*"))
    }


def _identity(report: dict[str, object]) -> list[dict[str, object]]:
    """A report's contracts with each file's destination and transport left out."""
    contracts: list[dict[str, Any]] = report["contracts"]  # type: ignore[assignment]
    return [
        {
            **contract,
            "files": [
                {key: value for key, value in item.items() if key not in ("path", "transport")}
                for item in contract["files"]
            ],
        }
        for contract in contracts
    ]


def test_a_layout_moves_every_destination_and_nothing_else(
    tmp_path: Path, cache: Cache, built: Built
) -> None:
    own = _placed(
        tmp_path / "own.json", [("raw/a.csv", ALPHA), ("b.csv", BETA)], target=f"{STUDY}/data"
    )
    # Shared: its target names another project.
    shared = _placed(
        tmp_path / "shared.json",
        [("reference/c.csv", GAMMA)],
        dataset=OTHER,
        target=f"another-study/data/{OTHER}",
    )
    opener = FakeOpener(
        _placed_served([("raw/a.csv", ALPHA), ("b.csv", BETA)])
        | _placed_served([("reference/c.csv", GAMMA)], dataset=OTHER)
    )
    files = RawFiles(cache, transport=RawTransportFactory.registry(opener=opener))
    placed = tmp_path / "placed"
    placed.mkdir()
    result = files.materialise([own, shared], placed, layout=ProjectLayout(STUDY))
    destinations = [
        f"{STUDY}/data/{DATASET}/raw/a.csv",
        f"{STUDY}/data/{DATASET}/b.csv",
        f"{STUDY}/data/{OTHER}/reference/c.csv",
    ]
    assert _files(placed) == dict(zip(destinations, (ALPHA, BETA, GAMMA), strict=True))
    assert [item["path"] for item in _report_files(result)] == destinations
    assert registry_downloads(result.value) == len(opener.requests) == 3
    # The default is each contract's own target. From the same cache: nothing is downloaded
    # again, no transport is built, and the report differs only in each file's destination.
    targets = tmp_path / "targets"
    targets.mkdir()
    default = files.materialise([own, shared], targets, layout=None)
    assert _files(targets) == {
        f"{STUDY}/data/raw/a.csv": ALPHA,
        f"{STUDY}/data/b.csv": BETA,
        f"another-study/data/{OTHER}/reference/c.csv": GAMMA,
    }
    assert len(opener.requests) == 3 and len(built.registry) == 1
    assert default.value["cache_hits"] == 3
    assert set(result.value) == set(default.value)
    assert _identity(result.value) == _identity(default.value)
    assert [item["source_path"] for item in _report_files(result)] == [
        f"datasets/{DATASET}/raw/a.csv",
        f"datasets/{DATASET}/b.csv",
        f"datasets/{OTHER}/reference/c.csv",
    ]
    assert [
        (record.dataset_id, record.artifact_sha256, record.size_bytes) for record in result.records
    ] == [
        (record.dataset_id, record.artifact_sha256, record.size_bytes) for record in default.records
    ]


def test_a_flat_layout_places_every_file_under_its_name(
    tmp_path: Path, cache: Cache, workspace: Path, built: Built
) -> None:
    a = _placed(tmp_path / "a.json", [("raw/a.csv", ALPHA), ("reference/b.csv", BETA)])
    # The same bytes under the same name in another dataset: one destination.
    b = _placed(tmp_path / "b.json", [("c.csv", GAMMA), ("copy/a.csv", ALPHA)], dataset=OTHER)
    for payload in (ALPHA, BETA, GAMMA):
        _store(cache, payload)
    files = RawFiles(cache, policy="offline")
    result = files.materialise([a, b], workspace, layout=ProjectLayout(STUDY, flat=True))
    assert _files(workspace) == {
        f"{STUDY}/data/a.csv": ALPHA,
        f"{STUDY}/data/b.csv": BETA,
        f"{STUDY}/data/c.csv": GAMMA,
    }
    assert [(item["source_path"], item["path"]) for item in _report_files(result)] == [
        (f"datasets/{DATASET}/raw/a.csv", f"{STUDY}/data/a.csv"),
        (f"datasets/{DATASET}/reference/b.csv", f"{STUDY}/data/b.csv"),
        (f"datasets/{OTHER}/c.csv", f"{STUDY}/data/c.csv"),
        (f"datasets/{OTHER}/copy/a.csv", f"{STUDY}/data/a.csv"),
    ]
    assert result.value["unique_destinations"] == 3 == len(result.records)
    assert [record.dataset_id for record in result.records] == [DATASET, DATASET, OTHER]


ALIASES = {
    "moved": "c.csv",
    "renamed": "raw/other.csv",
    "another case": "raw/C.csv",
    "another folder": "reference/c.csv",
}
"""A local path for the registry path ``raw/c.csv`` that is not that path: a local alias."""


@pytest.mark.parametrize("kind", sorted(ALIASES))
def test_a_local_alias_is_refused_by_a_layout_before_any_request(
    tmp_path: Path, cache: Cache, workspace: Path, built: Built, kind: str
) -> None:
    good = _placed(tmp_path / "good.json", [("a.csv", ALPHA)])
    aliased = _placed(
        tmp_path / "alias.json",
        [("b.csv", BETA), ("raw/c.csv", GAMMA)],
        alias=lambda name: ALIASES[kind] if name == "raw/c.csv" else name,
    )
    opener = FakeOpener(_placed_served([("a.csv", ALPHA), ("b.csv", BETA), ("raw/c.csv", GAMMA)]))
    files = RawFiles(cache, transport=RawTransportFactory.registry(opener=opener))
    with pytest.raises(ResolutionError) as raised:
        files.materialise([good, aliased], workspace, layout=ProjectLayout(STUDY))
    message = str(raised.value)
    assert message.startswith(
        "Raw contract 2 ('alias.json'), file 2: its local path is not its registry path below "
        "its dataset, so it is a local alias"
    )
    assert "explicit, reviewed mapping" in message and raised.value.policy == "canonical"
    assert "c.csv" not in message and "raw.githubusercontent.com" not in message
    assert opener.requests == [] and built.registry == [] and _tree(workspace) == {}
    # At the contracts' own targets, the alias is the contract's to choose.
    files.materialise([good, aliased], workspace)
    assert _files(workspace) == {
        "elsewhere/data/a.csv": ALPHA,
        "elsewhere/data/b.csv": BETA,
        f"elsewhere/data/{ALIASES[kind]}": GAMMA,
    }


@pytest.mark.parametrize(
    "project",
    ["..", "/srv", "C:", "a/../..", "a\\..\\.."],
    ids=["parent", "absolute", "drive", "climbing", "backslashes"],
)
def test_a_destination_that_would_leave_the_workspace_is_refused_before_anything_is_written(
    tmp_path: Path, cache: Cache, workspace: Path, built: Built, project: str
) -> None:
    (workspace / "kept.txt").write_bytes(b"kept")
    contract = _placed(tmp_path / "c.json", [("a.csv", ALPHA), ("b.csv", BETA)])
    _store(cache, ALPHA)
    layout = ProjectLayout(STUDY)
    # As if the project's check had let the value through: the destinations are checked again.
    object.__setattr__(layout, "project", project)
    before = _tree(tmp_path)
    opener = FakeOpener(_placed_served([("a.csv", ALPHA), ("b.csv", BETA)]))
    files = RawFiles(cache, transport=RawTransportFactory.registry(opener=opener))
    with pytest.raises(ResolutionError) as raised:
        files.materialise([contract], workspace, layout=layout)
    assert str(raised.value).startswith(
        "Raw contract 1 ('c.json'), file 1: its destination in the project layout would leave "
        "the workspace"
    )
    assert "a.csv" not in str(raised.value)
    if project != "..":
        assert project not in str(raised.value)
    # Nothing was requested, built, cached or written, in the workspace or beside it.
    assert opener.requests == [] and built.registry == []
    assert _tree(tmp_path) == before


@pytest.mark.parametrize(
    "project",
    [
        # Not one segment, or characters outside the set.
        *["", ".", "..", "a/b", "a\\b", "C:", "/srv", "a b", "café", "study\n", "a\tb"],
        *['a"b', "a*b", "a?b", "a<b", "a>b", "a|b", "data.example.org/x"],
        # A segment Windows would not keep as given: a trailing dot or space, a device name.
        *["a.", "study.", "a ", "CON", "con.txt", "nul", "Aux.tar.gz", "PRN", "LPT1", "COM9"],
        "com1.csv",
    ],
)
def test_a_project_is_one_path_segment(project: str) -> None:
    with pytest.raises(ResolutionError, match="is one path segment") as raised:
        ProjectLayout(project)
    assert raised.value.policy is None and raised.value.locations == ()
    if len(project.strip()) > 2:
        assert project.strip() not in str(raised.value)


@pytest.mark.parametrize(
    "project",
    ["study", "Example_Study-2", "v1.0", "v1.2", "a.b.c", "..a", "console", "COM10", "nul-x"],
)
def test_a_project_of_letters_digits_dashes_underscores_and_dots_is_accepted(
    project: str,
) -> None:
    layout = ProjectLayout(project, flat=True)
    assert (layout.project, layout.flat) == (project, True)
    assert ProjectLayout(project).flat is False


def test_a_layout_is_checked_before_anything_is_read(
    tmp_path: Path, cache: Cache, workspace: Path
) -> None:
    with pytest.raises(TypeError):
        ProjectLayout(1)  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        ProjectLayout(STUDY, flat="yes")  # type: ignore[arg-type]
    with pytest.raises(TypeError, match="A layout is a ProjectLayout"):
        RawFiles(cache).materialise(
            [tmp_path / "absent.json"],
            workspace,
            layout=STUDY,  # type: ignore[arg-type]
        )
    with pytest.raises(dataclasses.FrozenInstanceError):
        ProjectLayout(STUDY).project = ".."  # type: ignore[misc]


COLLISIONS: dict[str, tuple[bool, list[tuple[str, str, list[tuple[str, bytes]]]], str, str]] = {
    # (flat, contracts as (dataset, commit, files), the file refused, the file it collides with)
    "one contract": (
        True,
        [(DATASET, COMMIT, [("raw/a.csv", ALPHA), ("reference/a.csv", BETA)])],
        "Raw contract 1 ('c1.json'), file 2",
        "raw contract 1 ('c1.json'), file 1",
    ),
    "two contracts": (
        True,
        [
            (DATASET, COMMIT, [("raw/a.csv", ALPHA)]),
            (OTHER, COMMIT, [("c.csv", GAMMA), ("reference/a.csv", BETA)]),
        ],
        "Raw contract 2 ('c2.json'), file 2",
        "raw contract 1 ('c1.json'), file 1",
    ),
    "without case": (
        True,
        [(DATASET, COMMIT, [("raw/a.csv", ALPHA)]), (OTHER, COMMIT, [("reference/A.CSV", BETA)])],
        "Raw contract 2 ('c2.json'), file 1",
        "raw contract 1 ('c1.json'), file 1",
    ),
    "the same pin in another case": (
        True,
        [(DATASET, COMMIT, [("raw/a.csv", ALPHA)]), (OTHER, COMMIT, [("reference/A.csv", ALPHA)])],
        "Raw contract 2 ('c2.json'), file 1",
        "raw contract 1 ('c1.json'), file 1",
    ),
    "one dataset at two commits": (
        False,
        [(DATASET, COMMIT, [("a.csv", ALPHA)]), (DATASET, "d" * 40, [("a.csv", BETA)])],
        "Raw contract 2 ('c2.json'), file 1",
        "raw contract 1 ('c1.json'), file 1",
    ),
}


@pytest.mark.parametrize("case", sorted(COLLISIONS))
def test_two_pins_at_one_destination_of_a_layout_are_refused_before_any_request(
    tmp_path: Path, cache: Cache, workspace: Path, built: Built, case: str
) -> None:
    flat, specs, refused, first = COLLISIONS[case]
    contracts = [
        _placed(tmp_path / f"c{index}.json", entries, dataset=dataset, commit=commit)
        for index, (dataset, commit, entries) in enumerate(specs, 1)
    ]
    served: dict[str, bytes] = {}
    for dataset, commit, entries in specs:
        served |= _placed_served(entries, dataset=dataset, commit=commit)
    opener = FakeOpener(served)
    files = RawFiles(cache, transport=RawTransportFactory.registry(opener=opener))
    with pytest.raises(ResolutionError) as raised:
        files.materialise(contracts, workspace, layout=ProjectLayout(STUDY, flat=flat))
    message = str(raised.value)
    assert message.startswith(
        f"{refused}: its destination in the project layout is the destination of {first}, "
        "compared without case, with another pin or spelling"
    )
    assert ("(a flat layout keeps only each file's name)" in message) is flat
    assert "a.csv" not in message.casefold()
    assert opener.requests == [] and built.registry == [] and _tree(workspace) == {}
    if flat:
        # Placed by dataset, the same files have a destination each.
        result = files.materialise(contracts, workspace, layout=ProjectLayout(STUDY))
        assert result.value["unique_destinations"] == sum(len(entries) for *_, entries in specs)


def test_a_layout_reuses_a_verified_workspace_file_and_fails_closed_on_another(
    tmp_path: Path, cache: Cache, workspace: Path, built: Built
) -> None:
    contract = _placed(tmp_path / "c.json", THREE)
    layout = ProjectLayout(STUDY)
    placed = workspace / STUDY / "data" / DATASET
    placed.mkdir(parents=True)
    (placed / "a.csv").write_bytes(ALPHA)
    opener = FakeOpener(_placed_served(THREE))
    files = RawFiles(cache, transport=RawTransportFactory.registry(opener=opener))
    result = files.materialise([contract], workspace, layout=layout)
    # The file at the layout's destination is verified and reused; only the others are fetched.
    assert result.value["workspace_reused"] == 1 and registry_downloads(result.value) == 2
    assert _urls(opener) == [_url("b.csv"), _url("c.csv")]
    assert result.records[0].provider_id == "workspace"
    assert set(_files(workspace)) == {f"{STUDY}/data/{DATASET}/{name}" for name, _ in THREE}
    # Other bytes at a destination of the layout fail closed, before any request, unchanged.
    other = tmp_path / "other"
    (other / STUDY / "data" / DATASET).mkdir(parents=True)
    tampered = bytes([GAMMA[0] ^ 1]) + GAMMA[1:]
    (other / STUDY / "data" / DATASET / "c.csv").write_bytes(tampered)
    opener = FakeOpener(_placed_served(THREE))
    files = RawFiles(cache, transport=RawTransportFactory.registry(opener=opener))
    with pytest.raises(ResolutionError, match="refused before any request") as raised:
        files.materialise([contract], other, layout=layout)
    assert isinstance(raised.value.__cause__, RawDataError)
    assert opener.requests == [] and _files(other) == {f"{STUDY}/data/{DATASET}/c.csv": tampered}


def test_a_layout_publishes_only_verified_files_and_nothing_partial(
    tmp_path: Path, cache: Cache, workspace: Path, built: Built
) -> None:
    tampered = bytes([GAMMA[0] ^ 1]) + GAMMA[1:]
    opener = FakeOpener({**_placed_served(THREE), _url("c.csv"): tampered})
    files = RawFiles(cache, transport=RawTransportFactory.registry(opener=opener))
    with pytest.raises(VerificationFailed):
        files.materialise(
            [_placed(tmp_path / "c.json", THREE)], workspace, layout=ProjectLayout(STUDY)
        )
    assert _urls(opener) == [_url(name) for name, _ in THREE]
    assert _tree(workspace) == {}
    assert set(_files(cache.root(EntryKind.RAW))) == {f"sha256/{_sha(p)}" for p in (ALPHA, BETA)}
    assert cache.usage().temporary_files == 0 and cache.verify().ok
