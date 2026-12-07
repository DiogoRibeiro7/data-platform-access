"""Targets: provider IDs resolved from local settings only, lazily, without showing a value."""

from __future__ import annotations

import hashlib
from collections.abc import Iterator, Mapping
from pathlib import Path

import pytest
from data_platform_connectors.object_storage.local import LocalBlobStore
from data_platform_connectors.object_storage.roles import CURATED_PREFIX
from data_platform_connectors.object_storage.s3 import S3BlobStore
from data_platform_core.config.extensions import RegistryError
from data_platform_core.config.providers import Capability
from support.curated_archive import PUBLISHER_SETTINGS, READ_SETTINGS, record_r2
from support.network_guard import NetworkGuard, network_guard
from support.placed_archive import P1, P2, artifact_key, location

from data_platform_access import targets as targets_module
from data_platform_access.placements import PlacementError
from data_platform_access.router import Router
from data_platform_access.targets import (
    TARGETS_VARIABLE,
    ArtifactReader,
    ObjectStoreReader,
    ReaderSpec,
    TargetError,
    TargetRefused,
    Targets,
    reader_for,
    register_reader,
    target_variable,
)

PAYLOAD = b"example parquet bytes"
SHA256 = hashlib.sha256(PAYLOAD).hexdigest()
VALUES = [value for value in (*READ_SETTINGS.values(), *PUBLISHER_SETTINGS.values())]
"""Setting values no message may show."""


@pytest.fixture(autouse=True)
def _offline() -> Iterator[NetworkGuard]:
    with network_guard() as guard:
        yield guard
    assert guard.blocked == []


class Recording(Mapping[str, str]):
    """A settings mapping that records every name read."""

    def __init__(self, values: Mapping[str, str]) -> None:
        self.data = dict(values)
        self.read: list[str] = []

    def __getitem__(self, name: str) -> str:
        self.read.append(name)
        return self.data[name]

    def __iter__(self) -> Iterator[str]:
        self.read.append("*")
        return iter(self.data)

    def __len__(self) -> int:
        return len(self.data)


def _store(root: Path) -> Path:
    path = root / artifact_key(SHA256)
    path.parent.mkdir(parents=True)
    path.write_bytes(PAYLOAD)
    return root


def _settings(provider: str, value: str, **extra: str) -> dict[str, str]:
    return {TARGETS_VARIABLE: provider, target_variable(provider): value, **extra}


def _clean(error: BaseException, *values: str) -> None:
    text = str(error)
    for value in (*VALUES, *values):
        assert value not in text, text


def _read(reader: object) -> bytes:
    assert isinstance(reader, ArtifactReader)
    with reader.open_artifact(SHA256) as (length, stream):
        payload = stream.read()
    assert length == len(payload)
    return payload


# Laziness -------------------------------------------------------------------------------------


def test_making_targets_and_a_router_reads_no_setting(tmp_path: Path) -> None:
    settings = Recording(_settings(P1, f"local:{_store(tmp_path)}"))
    targets = Targets(settings)
    Router(targets)
    assert settings.read == []
    _read(targets.open(location(P1, SHA256)))
    assert TARGETS_VARIABLE in settings.read and target_variable(P1) in settings.read


def test_the_process_environment_is_read_when_a_location_is_opened(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    targets = Targets()
    for name, value in _settings(P1, f"local:{_store(tmp_path)}").items():
        monkeypatch.setenv(name, value)
    assert targets.providers() == (P1,)
    assert _read(targets.open(location(P1, SHA256))) == PAYLOAD


# Providers and settings -----------------------------------------------------------------------


def test_target_variables_are_derived_from_the_provider_id() -> None:
    assert target_variable(P1) == "DATA_PLATFORM_TARGET_EXAMPLE_A"
    assert target_variable("example-provider-2") == "DATA_PLATFORM_TARGET_EXAMPLE_PROVIDER_2"
    with pytest.raises(PlacementError):
        target_variable("https://example.invalid")


def test_the_providers_listed() -> None:
    assert Targets({}).providers() == ()
    assert Targets({TARGETS_VARIABLE: " "}).providers() == ()
    assert Targets({TARGETS_VARIABLE: f"{P1}, {P2}"}).providers() == (P1, P2)
    for value in ("https://example.invalid", "Example-A", f"{P1},,{P2}", "example_a", f"{P1},{P1}"):
        with pytest.raises(TargetError) as raised:
            Targets({TARGETS_VARIABLE: value}).providers()
        assert raised.value.settings == (TARGETS_VARIABLE,)
        _clean(raised.value, "example.invalid", "Example-A", "example_a")


def test_a_provider_that_is_not_listed_has_no_target(tmp_path: Path) -> None:
    targets = Targets({target_variable(P1): f"local:{tmp_path}"})
    with pytest.raises(TargetError, match="has no target on this machine") as raised:
        targets.setting(P1)
    assert raised.value.settings == (TARGETS_VARIABLE, target_variable(P1))
    _clean(raised.value, str(tmp_path))


@pytest.mark.parametrize(
    "value", ["", "local", "local:", ":/example", "Local:/example", "s 3:curated-read"]
)
def test_a_malformed_target_setting_is_refused_without_its_value(value: str) -> None:
    with pytest.raises(TargetError, match="<kind>:<argument>") as raised:
        Targets(_settings(P1, value)).setting(P1)
    assert raised.value.settings == (target_variable(P1),)
    if value not in ("", "local", "local:"):  # those are in the message's own example
        _clean(raised.value, value)


def test_a_setting_never_shows_its_argument(tmp_path: Path) -> None:
    setting = Targets(_settings(P1, f"local:{tmp_path}")).setting(P1)
    assert (setting.provider_id, setting.kind, setting.argument) == (P1, "local", str(tmp_path))
    assert str(tmp_path) not in repr(setting)


# The object-storage reader: local directories -------------------------------------------------


def test_a_local_target_reads_the_artifact(tmp_path: Path) -> None:
    reader = Targets(_settings(P1, f"local:{_store(tmp_path)}")).open(location(P1, SHA256))
    assert isinstance(reader, ObjectStoreReader)
    assert reader.provider_id == P1 and reader.least_privilege is None
    assert isinstance(reader.store, LocalBlobStore)
    assert _read(reader) == PAYLOAD
    assert str(tmp_path) not in repr(reader)


def test_a_local_target_is_never_created(tmp_path: Path) -> None:
    missing = tmp_path / "missing"
    for value in (f"local:{missing}", "local:relative/example"):
        with pytest.raises(TargetError, match="not an existing directory") as raised:
            Targets(_settings(P1, value)).open(location(P1, SHA256))
        assert raised.value.settings == (target_variable(P1),)
        _clean(raised.value, str(missing), "relative/example")
    assert not missing.exists()


def test_a_missing_artifact_is_file_not_found(tmp_path: Path) -> None:
    reader = Targets(_settings(P1, f"local:{tmp_path}")).open(location(P1, "0" * 64))
    assert isinstance(reader, ObjectStoreReader)
    with pytest.raises(FileNotFoundError), reader.open_artifact("0" * 64):
        pass
    for bad in ("0" * 63, "latest", "../" + "0" * 61):
        with pytest.raises(ValueError, match="full lowercase SHA-256"):
            reader.open_artifact(bad)


# The object-storage reader: S3-compatible targets ---------------------------------------------


def test_an_s3_target_uses_the_curated_read_role(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    built = record_r2(monkeypatch, _store(tmp_path))
    targets = Targets(_settings(P1, "s3:curated-read", **READ_SETTINGS))
    assert built.adapters == []
    reader = targets.open(location(P1, SHA256), require_least_privilege=True)
    assert isinstance(reader, ObjectStoreReader) and isinstance(reader.store, S3BlobStore)
    assert reader.least_privilege is True
    assert _read(reader) == PAYLOAD
    assert built.gets == [f"{CURATED_PREFIX}/{artifact_key(SHA256)}"]
    for value in READ_SETTINGS.values():
        assert value not in repr(reader)


def test_an_s3_target_may_read_its_role_from_prefixed_settings(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    built = record_r2(monkeypatch, _store(tmp_path))
    prefixed = {f"EXAMPLE_B_{name}": value for name, value in READ_SETTINGS.items()}
    reader = Targets(_settings(P2, "s3:curated-read:EXAMPLE_B_", **prefixed)).open(
        location(P2, SHA256)
    )
    assert _read(reader) == PAYLOAD and len(built.adapters) == 1
    # The unprefixed names are not this target's.
    with pytest.raises(TargetError) as raised:
        Targets(_settings(P2, "s3:curated-read:EXAMPLE_B_", **READ_SETTINGS)).open(
            location(P2, SHA256)
        )
    assert "EXAMPLE_B_DPL_CURATED_BUCKET" in raised.value.settings
    _clean(raised.value)


def test_an_s3_target_with_missing_settings_names_them_and_never_their_values() -> None:
    partial = {name: value for name, value in READ_SETTINGS.items() if name != "DPL_CURATED_BUCKET"}
    with pytest.raises(TargetError, match="DPL_CURATED_BUCKET") as raised:
        Targets(_settings(P1, "s3:curated-read", **partial)).open(location(P1, SHA256))
    assert "DPL_CURATED_BUCKET" in raised.value.settings
    _clean(raised.value)


def test_a_broader_credential_is_refused_when_least_privilege_is_required(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    built = record_r2(monkeypatch, _store(tmp_path))
    targets = Targets(_settings(P1, "s3:curated-read", **PUBLISHER_SETTINGS))
    with pytest.raises(TargetRefused, match="DPL_CURATED_ACCESS_KEY_ID") as raised:
        targets.open(location(P1, SHA256), require_least_privilege=True)
    assert raised.value.settings == ("DPL_CURATED_ACCESS_KEY_ID",)
    _clean(raised.value)
    assert built.adapters == []
    reader = targets.open(location(P1, SHA256))
    assert isinstance(reader, ObjectStoreReader) and reader.least_privilege is False


@pytest.mark.parametrize(
    "value",
    [
        "s3:curated-write",
        "s3:publisher",
        "s3:curated-read:example_",
        "s3:curated-read:EXAMPLE",
        "ftp:example",
        "http:example.invalid",
    ],
)
def test_an_unusable_target_kind_role_or_prefix_is_refused(value: str) -> None:
    with pytest.raises(TargetError) as raised:
        Targets(_settings(P1, value, **READ_SETTINGS)).open(location(P1, SHA256))
    assert raised.value.settings == (target_variable(P1),)
    _clean(raised.value, value, "example.invalid")


# The extension point --------------------------------------------------------------------------


def test_a_location_without_a_reader_is_refused(tmp_path: Path) -> None:
    serving = location(P1, SHA256, role="serving", engine="duckdb")
    with pytest.raises(TargetError, match="No reader is installed for duckdb/parquet"):
        Targets(_settings(P1, f"local:{tmp_path}")).open(serving)
    with pytest.raises(TypeError):
        Targets({}).open("example")  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        Targets("example")  # type: ignore[arg-type]


def test_readers_are_registered_by_engine_and_format(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(targets_module, "_readers", dict(targets_module._readers))
    installed = reader_for("s3", "parquet")
    assert installed is not None and installed.capability is Capability.OBJECT_STORAGE
    register_reader(installed)  # an equal registration is a no-op
    other = ReaderSpec("s3", "parquet", Capability.OBJECT_STORAGE, lambda *args: None)
    with pytest.raises(RegistryError):
        register_reader(other)
    assert reader_for("s3", "parquet") is installed
    assert reader_for("duckdb", "duckdb") is None
    later = ReaderSpec("duckdb", "duckdb", Capability.COLUMNAR_ANALYTICS, lambda *args: "x")
    register_reader(later)
    assert reader_for("duckdb", "duckdb") is later
    with pytest.raises(PlacementError):
        ReaderSpec("DuckDB", "duckdb", Capability.COLUMNAR_ANALYTICS, lambda *args: None)
    with pytest.raises(TypeError):
        ReaderSpec("duckdb", "duckdb", "analytics", lambda *args: None)  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        ReaderSpec("duckdb", "duckdb", Capability.COLUMNAR_ANALYTICS, "factory")  # type: ignore[arg-type]
    with pytest.raises(TypeError):
        register_reader("s3")  # type: ignore[arg-type]
