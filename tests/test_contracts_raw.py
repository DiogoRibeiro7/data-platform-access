"""Tests for pinned canonical research contracts and workspace materialization."""

from __future__ import annotations

import hashlib
import io
import json
from collections.abc import Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import BinaryIO
from unittest.mock import patch

import pytest
from data_platform_core.config.extensions import ExtensionPoint
from data_platform_lakehouse.raw import extensions
from data_platform_lakehouse.raw.cli import main
from data_platform_lakehouse.raw.mirror import RawDataError, RawPin, RawResolver
from support.network_guard import NetworkGuard, network_guard

from data_platform_access.contracts.raw import (
    RawContract,
    read_raw_contract,
    resolve_raw_contracts,
)

_COMMIT = "a" * 40
_BASE = f"https://raw.githubusercontent.com/DiogoRibeiro7/data/{_COMMIT}/datasets/example/"


@pytest.fixture(autouse=True)
def _offline() -> Iterator[NetworkGuard]:
    """Every test here runs with every socket connection blocked."""
    with network_guard() as guard:
        yield guard


def _resolve_contract_files(
    resolver: RawResolver, paths: tuple[Path, ...], workspace: Path
) -> dict[str, object]:
    """What the lab's ``raw_contracts_cli`` registers: read every contract, then resolve."""
    contracts = tuple(read_raw_contract(path) for path in paths)
    return resolve_raw_contracts(resolver, contracts, workspace)


@pytest.fixture
def registered(monkeypatch: pytest.MonkeyPatch) -> None:
    """Give the lakehouse's raw-data command the contract resolver the lab registers."""
    monkeypatch.setattr(extensions, "CONTRACT_RESOLVERS", ExtensionPoint("test resolvers"))
    monkeypatch.setattr(extensions, "_resolvers", [])
    extensions.register_contract_resolver(_resolve_contract_files)


def _entry(path: str = "raw/file.csv", payload: bytes = b"x,y\n1,2\n") -> dict[str, object]:
    return {
        "path": path,
        "url": _BASE + "raw/file.csv",
        "sha256": hashlib.sha256(payload).hexdigest(),
        "bytes": len(payload),
    }


def _contract(
    target: str = "article/data/example", entries: list[dict[str, object]] | None = None
) -> dict[str, object]:
    return {
        "schema_version": 1,
        "dataset": "example",
        "layer": "canonical",
        "repository": "DiogoRibeiro7/data",
        "commit": _COMMIT,
        "record": "datasets/example/metadata.yaml",
        "target": target,
        "files": [_entry()] if entries is None else entries,
    }


def _write(path: Path, payload: dict[str, object]) -> Path:
    path.write_text(json.dumps(payload), encoding="utf-8")
    return path


class Mirror:
    """In-memory registry mirror recording every remote GET."""

    def __init__(self) -> None:
        self.keys: list[str] = []
        self.payload = b"x,y\n1,2\n"

    @contextmanager
    def open_reader(self, key: str) -> Iterator[tuple[int, BinaryIO]]:
        self.keys.append(key)
        with io.BytesIO(self.payload) as stream:
            yield len(self.payload), stream


def test_batch_preserves_aliases_and_reuses_bytes(tmp_path: Path) -> None:
    a = read_raw_contract(_write(tmp_path / "a.json", _contract()))
    b = read_raw_contract(
        _write(tmp_path / "b.json", _contract("another/data", [_entry("external/file.csv")]))
    )
    mirror = Mirror()
    cache = tmp_path / "cache"
    resolver = RawResolver(cache, mirror_factory=lambda: mirror)
    result = resolve_raw_contracts(resolver, (a, b), tmp_path)
    assert result["r2_downloads"] == 1
    assert result["cache_hits"] == 1
    assert mirror.keys == [a.files[0].pin.key]
    assert (tmp_path / "article/data/example/raw/file.csv").read_bytes() == mirror.payload
    alias = tmp_path / "another/data/external/file.csv"
    assert alias.read_bytes() == mirror.payload
    assert b.files[0].source_path.as_posix() == "datasets/example/raw/file.csv"
    replay = resolve_raw_contracts(RawResolver(cache), (a, b), tmp_path)
    assert replay["workspace_reused"] == 2
    # Mutating research input must never mutate the shared cache.
    alias.write_bytes(b"changed")
    assert (cache / a.files[0].pin.key).read_bytes() == mirror.payload


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("layer", "external"),
        ("commit", "main"),
        ("repository", "other/data"),
        ("target", "../escape"),
        ("target", "C:/escape"),
        ("record", "datasets/other/metadata.yaml"),
        ("schema_version", True),
    ],
)
def test_invalid_contract_header(tmp_path: Path, field: str, value: object) -> None:
    contract = _contract()
    contract[field] = value
    with pytest.raises(RawDataError):
        read_raw_contract(_write(tmp_path / "bad.json", contract))


@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("path", "../escape"),
        ("path", "raw/../escape"),
        ("path", "raw\\file.csv"),
        ("path", "NUL.csv"),
        ("bytes", True),
        ("bytes", -1),
        ("sha256", "bad"),
        ("url", "https://example.com/data.csv"),
        ("url", _BASE + "../other/raw/file.csv"),
        ("url", _BASE + "raw/file.csv?token=x"),
    ],
)
def test_invalid_file_pin(tmp_path: Path, field: str, value: object) -> None:
    entry = _entry()
    entry[field] = value
    with pytest.raises(RawDataError):
        read_raw_contract(_write(tmp_path / "bad.json", _contract(entries=[entry])))


def test_destination_conflict_fails_before_network(tmp_path: Path) -> None:
    a = read_raw_contract(_write(tmp_path / "a.json", _contract()))
    b = read_raw_contract(
        _write(tmp_path / "b.json", _contract(entries=[_entry(payload=b"other")]))
    )
    mirror = Mirror()
    with pytest.raises(RawDataError, match="Conflicting"):
        resolve_raw_contracts(
            RawResolver(tmp_path / "cache", mirror_factory=lambda: mirror), (a, b), tmp_path
        )
    assert mirror.keys == []
    assert not (tmp_path / "article").exists()


def test_file_directory_conflict(tmp_path: Path) -> None:
    a = read_raw_contract(_write(tmp_path / "a.json", _contract("article", [_entry("data")])))
    b = read_raw_contract(_write(tmp_path / "b.json", _contract("article/data")))
    with pytest.raises(RawDataError, match="overlap"):
        resolve_raw_contracts(RawResolver(tmp_path / "cache"), (a, b), tmp_path)


def test_existing_corrupt_destination_fails_before_remote_access(tmp_path: Path) -> None:
    a = read_raw_contract(_write(tmp_path / "a.json", _contract()))
    b = read_raw_contract(_write(tmp_path / "b.json", _contract("other")))
    dest = tmp_path / b.files[0].destination
    dest.parent.mkdir(parents=True)
    dest.write_bytes(b"corrupt")
    mirror = Mirror()
    with pytest.raises(RawDataError):
        resolve_raw_contracts(
            RawResolver(tmp_path / "cache", mirror_factory=lambda: mirror), (a, b), tmp_path
        )
    assert mirror.keys == []
    assert dest.read_bytes() == b"corrupt"
    assert not (tmp_path / a.files[0].destination).exists()


@pytest.mark.usefixtures("registered")
def test_cli_batch_offline_and_credential_free(
    tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    a = _write(tmp_path / "a.json", _contract())
    b = _write(tmp_path / "b.json", _contract("another/data"))
    cache = tmp_path / "cache"
    mirror = Mirror()
    pin = RawPin(hashlib.sha256(mirror.payload).hexdigest(), len(mirror.payload))
    RawResolver(cache, mirror_factory=lambda: mirror).resolve(pin)
    with patch("data_platform_lakehouse.raw.cli.S3BlobStore.from_boto3") as constructor:
        main(
            [
                "--contract",
                str(a),
                "--contract",
                str(b),
                "--workspace",
                str(tmp_path),
                "--cache-root",
                str(cache),
                "--backend",
                "r2",
            ],
            environ={},
        )
        constructor.assert_not_called()
    report = json.loads(capsys.readouterr().out)
    assert report["unique_destinations"] == 2
    assert report["cache_hits"] == 2
    assert report["contracts"][0]["contract_sha256"] == hashlib.sha256(a.read_bytes()).hexdigest()


@pytest.mark.usefixtures("registered")
def test_cli_invalid_later_contract_does_not_resolve(tmp_path: Path) -> None:
    a = _write(tmp_path / "a.json", _contract())
    bad = _contract()
    bad["layer"] = "external"
    b = _write(tmp_path / "bad.json", bad)
    with (
        patch("data_platform_lakehouse.raw.cli.S3BlobStore.from_boto3") as constructor,
        pytest.raises(SystemExit) as exc,
    ):
        main(
            [
                "--contract",
                str(a),
                "--contract",
                str(b),
                "--workspace",
                str(tmp_path),
                "--backend",
                "r2",
            ],
            environ={},
        )
    assert exc.value.code == 1
    constructor.assert_not_called()
    assert not (tmp_path / "article").exists()


# Added here: the access SDK's retrieval rules, as the copied contract code keeps them.


class FailingMirror(Mirror):
    """A mirror that serves other bytes, announces another length, or fails to open."""

    def __init__(self, *, payload: bytes | None = None, length: int | None = None) -> None:
        super().__init__()
        self.length = length
        self.fail = payload is None and length is None
        self.consumed: int | None = None
        if payload is not None:
            self.payload = payload

    @contextmanager
    def open_reader(self, key: str) -> Iterator[tuple[int, BinaryIO]]:
        self.keys.append(key)
        if self.fail:
            raise OSError("mirror unavailable")
        with io.BytesIO(self.payload) as stream:
            try:
                yield (len(self.payload) if self.length is None else self.length), stream
            finally:
                self.consumed = stream.tell()


def _contracts(tmp_path: Path) -> tuple[RawContract, ...]:
    return (
        read_raw_contract(_write(tmp_path / "a.json", _contract())),
        read_raw_contract(
            _write(tmp_path / "b.json", _contract("another/data", [_entry("external/file.csv")]))
        ),
    )


def _files(root: Path) -> list[str]:
    return sorted(path.relative_to(root).as_posix() for path in root.rglob("*") if path.is_file())


def test_offline_a_missing_object_is_an_error_and_no_mirror_exists(tmp_path: Path) -> None:
    """No silent upstream fallback: without a mirror, a miss fails and nothing is written."""
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    with pytest.raises(RawDataError, match=r"^Raw object is not in the offline cache\.$"):
        resolve_raw_contracts(RawResolver(tmp_path / "cache"), _contracts(tmp_path), workspace)
    assert _files(workspace) == []


@pytest.mark.parametrize(
    ("payload", "length", "message"),
    [
        (None, None, "^mirror unavailable$"),
        (b"x,y\n1,3\n", None, r"^Raw object length or SHA-256 does not match the trusted pin\.$"),
        (None, 9, r"^Mirror length does not match the trusted pin\.$"),
    ],
    ids=["unavailable", "tampered", "announced length"],
)
def test_a_failed_read_stops_the_batch_and_nothing_else_is_tried(
    tmp_path: Path, payload: bytes | None, length: int | None, message: str
) -> None:
    """No switch of transport after a failure, and unverified bytes are never published."""
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    cache = tmp_path / "cache"
    mirror = FailingMirror(payload=payload, length=length)
    opened: list[FailingMirror] = []

    def factory() -> FailingMirror:
        opened.append(mirror)
        return mirror

    resolver = RawResolver(cache, mirror_factory=factory)
    with pytest.raises((RawDataError, OSError), match=message):
        resolve_raw_contracts(resolver, _contracts(tmp_path), workspace)
    assert len(opened) == 1 and len(mirror.keys) == 1
    assert _files(workspace) == []
    assert _files(cache) == []


def test_a_corrupt_cache_entry_fails_closed_and_stays(tmp_path: Path) -> None:
    """A corrupt cache entry is not fetched again, replaced or deleted."""
    a, b = _contracts(tmp_path)
    cache = tmp_path / "cache"
    entry = cache / a.files[0].pin.key
    entry.parent.mkdir(parents=True)
    entry.write_bytes(b"x,y\n1,3\n")
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    mirror = Mirror()
    with pytest.raises(RawDataError, match="does not match the trusted pin"):
        resolve_raw_contracts(RawResolver(cache, mirror_factory=lambda: mirror), (a, b), workspace)
    assert mirror.keys == []
    assert entry.read_bytes() == b"x,y\n1,3\n"
    assert _files(workspace) == []


def test_every_existing_destination_is_verified_before_any_request(tmp_path: Path) -> None:
    """Every read is verified: a destination of the right size but other bytes fails first."""
    a, b = _contracts(tmp_path)
    workspace = tmp_path / "workspace"
    destination = workspace / b.files[0].destination
    destination.parent.mkdir(parents=True)
    destination.write_bytes(b"x,y\n1,3\n")
    mirror = Mirror()
    with pytest.raises(RawDataError, match="does not match the trusted pin"):
        resolve_raw_contracts(
            RawResolver(tmp_path / "cache", mirror_factory=lambda: mirror), (a, b), workspace
        )
    assert mirror.keys == []
    assert destination.read_bytes() == b"x,y\n1,3\n"


def test_copies_are_atomic_independent_and_leave_no_temporary_file(tmp_path: Path) -> None:
    """Each destination is a verified copy linked into place; existing ones are re-verified."""
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    cache = tmp_path / "cache"
    mirror = Mirror()
    contracts = _contracts(tmp_path)
    resolver = RawResolver(cache, mirror_factory=lambda: mirror)
    report = resolve_raw_contracts(resolver, contracts, workspace)
    assert _files(workspace) == [
        "another/data/external/file.csv",
        "article/data/example/raw/file.csv",
    ]
    assert _files(cache) == [contracts[0].files[0].pin.key]
    for name in _files(workspace):
        assert (workspace / name).stat().st_nlink == 1
    assert report["workspace_reused"] == 0
    again = resolve_raw_contracts(RawResolver(cache), contracts, workspace)
    assert again["workspace_reused"] == 2 and again["cache_hits"] == 0


def test_an_oversized_contract_is_refused_before_it_is_parsed(tmp_path: Path) -> None:
    """Size limits come first: at most 4 MiB of a contract is read, and never parsed whole."""
    oversized = tmp_path / "oversized.json"
    oversized.write_bytes(b"{" + b" " * (4 * 1024 * 1024))
    with pytest.raises(RawDataError, match=r"^Consumer contract exceeds the supported size\.$"):
        read_raw_contract(oversized)
    largest = tmp_path / "largest.json"
    document = json.dumps(_contract()).encode("utf-8")
    largest.write_bytes(document + b" " * (4 * 1024 * 1024 - len(document)))
    assert (
        read_raw_contract(largest).files
        == read_raw_contract(_write(tmp_path / "a.json", _contract())).files
    )


def test_an_announced_length_other_than_the_pin_is_refused_before_the_body_is_read(
    tmp_path: Path,
) -> None:
    workspace = tmp_path / "workspace"
    workspace.mkdir()
    mirror = FailingMirror(length=9)
    resolver = RawResolver(tmp_path / "cache", mirror_factory=lambda: mirror)
    with pytest.raises(RawDataError, match=r"^Mirror length does not match the trusted pin\.$"):
        resolve_raw_contracts(resolver, _contracts(tmp_path), workspace)
    assert mirror.consumed == 0


@pytest.mark.parametrize(
    "url",
    [
        _BASE + "raw/file.csv?token=fake-token",
        _BASE + "raw/file.csv#fake-token",
        _BASE.replace("https://", "https://user:fake-token@") + "raw/file.csv",
        "https://example.invalid/fake-token/data.csv",
    ],
)
def test_a_refused_url_is_never_repeated_in_the_error(tmp_path: Path, url: str) -> None:
    """Error messages carry no credential, token, signed URL or query string."""
    entry = _entry()
    entry["url"] = url
    with pytest.raises(RawDataError) as error:
        read_raw_contract(_write(tmp_path / "bad.json", _contract(entries=[entry])))
    assert str(error.value) == "Canonical URL does not match the pinned registry dataset."
    assert "fake-token" not in repr(error.value)


@pytest.mark.parametrize(
    ("field", "value"),
    [("commit", "main"), ("commit", _COMMIT[:7]), ("commit", _COMMIT.upper())],
)
def test_a_commit_must_be_a_full_lowercase_sha(tmp_path: Path, field: str, value: str) -> None:
    """No version substitution: a branch, a short SHA or another spelling is refused."""
    contract = _contract()
    contract[field] = value
    with pytest.raises(RawDataError, match="full registry commit"):
        read_raw_contract(_write(tmp_path / "bad.json", contract))


@pytest.mark.parametrize("value", ["latest", "bad", "A" * 64, "a" * 63])
def test_a_file_must_be_pinned_by_a_full_lowercase_sha256(tmp_path: Path, value: str) -> None:
    entry = _entry()
    entry["sha256"] = value
    with pytest.raises(RawDataError, match=r"^Expected a lowercase SHA-256 digest\.$"):
        read_raw_contract(_write(tmp_path / "bad.json", _contract(entries=[entry])))


def test_the_contract_identity_is_the_sha256_of_its_exact_bytes(tmp_path: Path) -> None:
    compact = _write(tmp_path / "compact.json", _contract())
    spaced = tmp_path / "spaced.json"
    spaced.write_text(json.dumps(_contract(), indent=2), encoding="utf-8")
    one, two = read_raw_contract(compact), read_raw_contract(spaced)
    assert one.files == two.files
    assert one.contract_sha256 == hashlib.sha256(compact.read_bytes()).hexdigest()
    assert two.contract_sha256 == hashlib.sha256(spaced.read_bytes()).hexdigest()
    assert one.contract_sha256 != two.contract_sha256
