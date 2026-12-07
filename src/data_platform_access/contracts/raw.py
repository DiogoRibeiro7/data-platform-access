"""Resolve existing canonical source contracts of consumers through the raw mirror."""

from __future__ import annotations

import hashlib
import json
import re
import tempfile
from dataclasses import dataclass
from pathlib import Path, PurePosixPath
from typing import cast
from urllib.parse import unquote, urlsplit

from data_platform_lakehouse.raw.mirror import RawDataError, RawPin, RawResolver, verify_raw_stream

_REPOSITORY = "DiogoRibeiro7/data"
_COMMIT = re.compile(r"[0-9a-f]{40}")
_DATASET = re.compile(r"[a-z0-9]+(?:-[a-z0-9]+)*")
_MAX_CONTRACT = 4 * 1024 * 1024


def _mapping(value: object) -> dict[str, object]:
    if not isinstance(value, dict) or not all(isinstance(key, str) for key in value):
        raise RawDataError("Expected a JSON object in the consumer contract.")
    return cast(dict[str, object], value)


def _string(value: object) -> str:
    if not isinstance(value, str) or not value:
        raise RawDataError("Expected a nonempty string in the consumer contract.")
    return value


def _relative(value: object) -> PurePosixPath:
    """Reject ambiguous, absolute and traversing paths on both POSIX and Windows."""
    name = _string(value)
    components = name.split("/")
    if any(
        part in {"", ".", ".."}
        or part.endswith((".", " "))
        or any(ord(char) < 32 or ord(char) == 127 or char in '\\:*?"<>|' for char in part)
        for part in components
    ):
        raise RawDataError("Unsafe relative path in the consumer contract.")
    # Reject Windows device names even when running on POSIX.
    if any(
        part.split(".", 1)[0].upper() in {"CON", "PRN", "AUX", "NUL"}
        or re.fullmatch(r"(?:COM|LPT)[1-9]", part.split(".", 1)[0].upper())
        for part in components
    ):
        raise RawDataError("Reserved destination path in the consumer contract.")
    return PurePosixPath(name)


@dataclass(frozen=True, slots=True)
class ContractFile:
    """One canonical source file and its original analysis-relative destination."""

    source_path: PurePosixPath
    destination: PurePosixPath
    pin: RawPin


@dataclass(frozen=True, slots=True)
class RawContract:
    """Reviewed canonical consumer contract and its exact document identity."""

    dataset: str
    commit: str
    contract_sha256: str
    files: tuple[ContractFile, ...]


def read_raw_contract(path: Path) -> RawContract:
    """Validate a v1 multi-file canonical contract without network access.

    Source URLs are checked for consistency with the trusted registry commit;
    they are never contacted. A local alias need not equal its registry path.
    """
    with path.open("rb") as stream:
        payload = stream.read(_MAX_CONTRACT + 1)
    if len(payload) > _MAX_CONTRACT:
        raise RawDataError("Consumer contract exceeds the supported size.")
    try:
        raw = _mapping(json.loads(payload))
    except ValueError as exc:
        raise RawDataError("Invalid consumer contract JSON.") from exc
    if (
        type(raw.get("schema_version")) is not int
        or raw["schema_version"] != 1
        or raw.get("layer") != "canonical"
        or raw.get("repository") != _REPOSITORY
    ):
        raise RawDataError("Only canonical v1 registry file-list contracts are supported.")
    dataset = _string(raw.get("dataset"))
    commit = _string(raw.get("commit"))
    if _DATASET.fullmatch(dataset) is None or _COMMIT.fullmatch(commit) is None:
        raise RawDataError("Expected a canonical dataset ID and full registry commit.")
    prefix = f"datasets/{dataset}/"
    if raw.get("record") != f"{prefix}metadata.yaml":
        raise RawDataError("Registry metadata path does not match the dataset.")
    target = _relative(raw.get("target"))
    entries = raw.get("files")
    if not isinstance(entries, list) or not entries:
        raise RawDataError("Expected a nonempty canonical file list.")
    files: list[ContractFile] = []
    destinations: set[PurePosixPath] = set()
    for entry in entries:
        item = _mapping(entry)
        local = target / _relative(item.get("path"))
        size = item.get("bytes")
        if not isinstance(size, int) or isinstance(size, bool):
            raise RawDataError("Each canonical file must have an exact byte count.")
        pin = RawPin(_string(item.get("sha256")), size)
        url = urlsplit(_string(item.get("url")))
        source = unquote(url.path, errors="strict")
        expected = f"/{_REPOSITORY}/{commit}/{prefix}"
        if (
            url.scheme != "https"
            or url.netloc != "raw.githubusercontent.com"
            or url.query
            or url.fragment
            or not source.startswith(expected)
        ):
            raise RawDataError("Canonical URL does not match the pinned registry dataset.")
        source_path = PurePosixPath(prefix) / _relative(source[len(expected) :])
        if local in destinations:
            raise RawDataError("Duplicate destination inside a consumer contract.")
        destinations.add(local)
        files.append(ContractFile(source_path, local, pin))
    return RawContract(dataset, commit, hashlib.sha256(payload).hexdigest(), tuple(files))


def _destination(root: Path, relative: PurePosixPath) -> Path:
    """Reject symlinks and non-directory ancestors in a trusted workspace."""
    target = root
    for part in relative.parts:
        if target.exists() and not target.is_dir():
            raise RawDataError("A destination ancestor is not a directory.")
        target = target / part
        if target.is_symlink():
            raise RawDataError("Symlinks are not supported in destination paths.")
    if not target.resolve().is_relative_to(root):
        raise RawDataError("Destination escapes the workspace.")
    return target


def _verify_existing(path: Path, pin: RawPin) -> bool:
    if not path.exists():
        return False
    if not path.is_file() or path.is_symlink():
        raise RawDataError("Destination is not a regular file.")
    with path.open("rb") as stream:
        verify_raw_stream(stream, pin)
    return True


def _copy_verified(source: Path, destination: Path, pin: RawPin) -> None:
    """Create an independent verified copy; never hard-link mutable analysis to cache."""
    destination.parent.mkdir(parents=True, exist_ok=True)
    temporary: Path | None = None
    try:
        with (
            source.open("rb") as stream,
            tempfile.NamedTemporaryFile(dir=destination.parent, delete=False) as output,
        ):
            temporary = Path(output.name)
            verify_raw_stream(stream, pin, output.write)
        assert temporary is not None
        try:
            destination.hardlink_to(temporary)
        except FileExistsError:
            if not _verify_existing(destination, pin):
                raise RawDataError("Destination changed during publication.") from None
    finally:
        if temporary is not None:
            temporary.unlink(missing_ok=True)


def resolve_raw_contracts(
    resolver: RawResolver, contracts: tuple[RawContract, ...], workspace: Path
) -> dict[str, object]:
    """Preflight a batch, then materialize exact files at their existing local paths.

    Matching existing files are reused. Valid earlier cache objects and outputs
    may remain after a failure; the batch returns success only when every file
    is verified. No existing destination is overwritten.
    """
    root = workspace.expanduser().resolve()
    if not contracts or not root.is_dir():
        raise RawDataError("Select contracts and an existing research workspace.")
    selections: dict[str, ContractFile] = {}
    sizes: dict[str, int] = {}
    for contract in contracts:
        for item in contract.files:
            key = item.destination.as_posix().casefold()
            previous = selections.get(key)
            if previous is not None and (
                previous.destination != item.destination or previous.pin != item.pin
            ):
                raise RawDataError("Conflicting consumer destination paths.")
            selections[key] = item
            previous_size = sizes.setdefault(item.pin.sha256, item.pin.size_bytes)
            if previous_size != item.pin.size_bytes:
                raise RawDataError("Conflicting byte counts for the same object.")
    for key in selections:
        if any(str(parent) in selections for parent in PurePosixPath(key).parents):
            raise RawDataError("Consumer destinations overlap as file and directory.")

    # Check every destination before making requests or writing anything.
    existing: set[str] = set()
    for key, item in selections.items():
        dest = _destination(root, item.destination)
        if dest.is_relative_to(resolver.cache_root) or resolver.cache_root.is_relative_to(dest):
            raise RawDataError("Research destinations must not overlap the shared cache.")
        if _verify_existing(dest, item.pin):
            existing.add(key)

    transports: dict[str, str] = {}
    for key, item in selections.items():
        if key in existing:
            transports[key] = "workspace"
            continue
        dest = _destination(root, item.destination)
        result = resolver.resolve(item.pin)
        _copy_verified(result.path, dest, item.pin)
        transports[key] = result.transport

    return {
        "contracts": [
            {
                "dataset": contract.dataset,
                "repository": _REPOSITORY,
                "commit": contract.commit,
                "contract_sha256": contract.contract_sha256,
                "files": [
                    {
                        "source_path": item.source_path.as_posix(),
                        "path": item.destination.as_posix(),
                        "sha256": item.pin.sha256,
                        "size_bytes": item.pin.size_bytes,
                        "transport": transports[item.destination.as_posix().casefold()],
                    }
                    for item in contract.files
                ],
            }
            for contract in contracts
        ],
        "unique_destinations": len(selections),
        "workspace_reused": len(existing),
        "r2_downloads": sum(transport == "r2" for transport in transports.values()),
        "cache_hits": sum(transport == "cache" for transport in transports.values()),
    }
