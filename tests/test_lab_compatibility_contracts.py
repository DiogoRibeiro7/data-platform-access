"""Compatibility with the lab's article and raw-file contracts, frozen by value.

``contracts.article`` and ``contracts.raw`` are the lab's ``research/contracts.py`` and
``research/raw_contracts.py``, copied; the catalogue and the raw resolver under them are the
lakehouse's copies of the lab's ``research/catalog.py`` and ``research/raw.py``. A contract the
lab reads must read here to the same identity, resolve to the same report and fail with the same
error.

The code between the ``shared cases`` markers below is the scenario code. It was run, extracted
from this file, against the lab's modules at ``LAB_COMMIT`` (a ``git archive`` export of
``python/src``, with DataExcept 1.2.0, core v0.2.0 and connectors v0.1.0) on Python 3.11, 3.12,
3.13 and 3.14, which agreed, and its result is frozen in ``GOLDEN`` with its key order. It covers:

* ``RawContract.contract_sha256`` and every parsed field of four raw contracts
  (``raw_contracts.py`` line 131), and 44 more documents: 43 refused, each with its error, and
  one accepted;
* ``resolve_raw_contracts`` reports (lines 229-253): a first batch through a recording mirror,
  a replay from the workspace, the same batch from the cache alone, and 16 refused batches, each
  with the mirror requests and the workspace and cache listings it left;
* ``read_contract`` (``contracts.py`` lines 38-86) of four article contracts and 35 refused ones,
  and ``resolve_contract`` (lines 89-97) through the archive and offline, with each cached path
  relative to the cache root, and 6 refused resolutions.

The archive is the lakehouse's v1 fixture (``tests/fixtures/archive_v1``), which the lab's own
code produced at the source commit; the raw files are example bytes at an example commit.

The URL checks of ``contracts.raw`` are the lab's, so a raw contract the lab accepts parses here.
:class:`~data_platform_access.transports.registry.RegistryLocation` is stricter, and the last
tests here list the URLs ``contracts.raw`` accepts that it refuses.
"""

from __future__ import annotations

import hashlib
import io
import json
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from types import SimpleNamespace
from typing import Any, BinaryIO

import pytest
from data_platform_connectors.object_storage.local import LocalBlobStore
from data_platform_lakehouse.archive import catalogue
from data_platform_lakehouse.raw import mirror
from support.network_guard import NetworkGuard, network_guard
from test_lab_compatibility_registry import COMMIT as URL_COMMIT
from test_lab_compatibility_registry import FROZEN_URLS, STRICTER, URL_CASES

from data_platform_access.contracts import article, raw
from data_platform_access.transports.registry import RegistryLocation, RegistryRefused

LAB_COMMIT = "d8ad4d5172dd04691b3c634fe0d9690c249b4dc3"
TESTS = Path(__file__).resolve().parent
FIXTURE = TESTS / "fixtures" / "archive_v1"
GOLDEN = TESTS / "golden" / "lab-contracts-d8ad4d5.json"
MODULES = SimpleNamespace(
    article=article,
    raw=raw,
    catalogue=catalogue,
    mirror=mirror,
    LocalBlobStore=LocalBlobStore,
)
"""The modules the scenario runs against here; the lab's own ran it for the golden file."""


@pytest.fixture(autouse=True)
def _offline() -> Iterator[NetworkGuard]:
    with network_guard() as guard:
        yield guard


# --- shared cases: begin ---
COMMIT = "0123456789abcdef0123456789abcdef01234567"
"""An example registry commit, not a real one."""
REGISTRY = f"https://raw.githubusercontent.com/DiogoRibeiro7/data/{COMMIT}/datasets"
IDENTITY = "bd9f502d07468b8d4435083422753edaceb43c6b681dc7c459c55ef2b466b5e7"
"""The v1 catalogue of the archive fixture."""
PAYLOADS = {
    "values": b"year,value\n2024,1.5\n2025,2.5\n",
    "notes": b"Example notes.\n",
    "empty": b"",
    "large": bytes(range(256)) * 4097,
}
"""Example raw files; ``large`` spans two of the resolver's 1 MiB chunks."""


def digest(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def outcome(function: Callable[[], Any]) -> dict[str, Any]:
    """The value of ``function()``, or the class and message of what it raised."""
    try:
        value = function()
    except Exception as error:
        return {"error": type(error).__name__, "message": str(error)}
    return {"value": value}


def listing(root: Path) -> list[str]:
    """Every file below ``root``, relative, with its size: leftover temporary files show."""
    if not root.exists():
        return []
    return sorted(
        f"{path.relative_to(root).as_posix()} {path.stat().st_size}"
        for path in root.rglob("*")
        if path.is_file()
    )


class RecordingMirror:
    """A raw mirror that serves example bytes by key and records every request."""

    def __init__(self, log: list[str], *, served: dict[str, bytes] | None = None) -> None:
        self.log = log
        self.objects = {f"sha256/{digest(payload)}": payload for payload in PAYLOADS.values()}
        self.served = served or {}
        self.lengths: dict[str, int] = {}

    @contextmanager
    def open_reader(self, key: str) -> Iterator[tuple[int, BinaryIO]]:
        self.log.append(key)
        payload = self.served.get(key, self.objects[key])
        with io.BytesIO(payload) as stream:
            yield self.lengths.get(key, len(payload)), stream


def file_entry(
    path: str, source: str, name: str, *, dataset: str = "example", **changes: object
) -> dict[str, object]:
    payload = PAYLOADS[name]
    entry: dict[str, object] = {
        "path": path,
        "url": f"{REGISTRY}/{dataset}/{source}",
        "sha256": digest(payload),
        "bytes": len(payload),
    }
    entry.update(changes)
    return entry


def raw_document(
    target: str, files: list[dict[str, object]], *, dataset: str = "example", **changes: object
) -> dict[str, object]:
    document: dict[str, object] = {
        "schema_version": 1,
        "dataset": dataset,
        "layer": "canonical",
        "repository": "DiogoRibeiro7/data",
        "commit": COMMIT,
        "record": f"datasets/{dataset}/metadata.yaml",
        "target": target,
        "files": files,
    }
    document.update(changes)
    return document


def pretty(document: object) -> bytes:
    return (json.dumps(document, indent=2) + "\n").encode("utf-8")


VALUES = file_entry("raw/values.csv", "raw/values.csv", "values")
RAW_CONTRACTS = {
    "a.json": pretty(
        raw_document(
            "article/data/example",
            [VALUES, file_entry("raw/notes.txt", "raw/notes.txt", "notes")],
        )
    ),
    "b.json": json.dumps(
        raw_document(
            "another/data",
            [
                file_entry(
                    "external/values.csv", "raw/values.csv", "values", dataset="multi-word-2"
                ),
                file_entry("empty.csv", "raw/empty.csv", "empty", dataset="multi-word-2"),
                file_entry("big.bin", "raw/big%20file.bin", "large", dataset="multi-word-2"),
            ],
            dataset="multi-word-2",
        )
    ).encode("utf-8"),
    "c.json": pretty(
        raw_document(
            "article/data/example",
            [file_entry("raw/values.csv", "raw/%76alues.csv", "values")],
        )
    ),
    "d.json": b"\xef\xbb\xbf" + pretty(raw_document("d", [VALUES])),
}
"""Four contracts: ``c`` selects one of ``a``'s files again; ``d`` starts with a byte-order mark."""


def raw_refusals() -> dict[str, bytes]:
    def changed(**changes: object) -> bytes:
        document = raw_document("article/data/example", [VALUES])
        document.update(changes)
        return pretty(document)

    def file(**changes: object) -> bytes:
        entry = dict(VALUES)
        entry.update(changes)
        return pretty(raw_document("article/data/example", [entry]))

    url = f"{REGISTRY}/example/raw/values.csv"
    return {
        "not JSON": b"{",
        "a list": b"[]",
        "schema version true": changed(schema_version=True),
        "schema version 2": changed(schema_version=2),
        "another layer": changed(layer="external"),
        "another repository": changed(repository="other/data"),
        "no repository": pretty(
            {key: value for key, value in json.loads(changed()).items() if key != "repository"}
        ),
        "an uppercase dataset": changed(dataset="Example"),
        "an empty dataset": changed(dataset=""),
        "a numeric dataset": changed(dataset=7),
        "a branch": changed(commit="main"),
        "a short commit": changed(commit=COMMIT[:7]),
        "an uppercase commit": changed(commit=COMMIT.upper()),
        "another record": changed(record="datasets/other/metadata.yaml"),
        "a traversing target": changed(target="../escape"),
        "a drive target": changed(target="C:/escape"),
        "a reserved target": changed(target="article/NUL"),
        "an empty target": changed(target=""),
        "no files": changed(files=[]),
        "files as an object": changed(files={}),
        "a file as a string": changed(files=["raw/values.csv"]),
        "bytes true": file(bytes=True),
        "bytes negative": file(bytes=-1),
        "bytes float": file(bytes=29.0),
        "bytes as text": file(bytes="29"),
        "sha256 latest": file(sha256="latest"),
        "sha256 uppercase": file(sha256=str(VALUES["sha256"]).upper()),
        "a traversing path": file(path="../escape"),
        "a backslash path": file(path="raw\\values.csv"),
        "a reserved path": file(path="NUL.csv"),
        "an http URL": file(url=url.replace("https:", "http:")),
        "another host": file(url=url.replace("raw.githubusercontent.com", "example.invalid")),
        "credentials in the URL": file(url=url.replace("https://", "https://user:fake-token@")),
        "another commit": file(url=url.replace(COMMIT, "f" * 40)),
        "another dataset": file(url=url.replace("/example/", "/other/")),
        "a traversing URL": file(url=f"{REGISTRY}/example/../other/raw/values.csv"),
        "a query": file(url=url + "?token=fake-token"),
        "a fragment": file(url=url + "#fake-token"),
        "an undecodable URL": file(url=f"{REGISTRY}/example/raw/%ff.csv"),
        "the metadata record as a file, accepted": file(
            url=f"{REGISTRY}/example/metadata.yaml", path="metadata.yaml"
        ),
        "a relative URL": file(url="datasets/example/raw/values.csv"),
        "no URL": pretty(
            raw_document(
                "article/data/example",
                [{key: value for key, value in VALUES.items() if key != "url"}],
            )
        ),
        "a duplicate destination": pretty(raw_document("article/data/example", [VALUES, VALUES])),
        "too large": b"{" + b" " * (4 * 1024 * 1024),
    }


def describe_raw(contract: Any) -> dict[str, object]:
    return {
        "dataset": contract.dataset,
        "commit": contract.commit,
        "contract_sha256": contract.contract_sha256,
        "files": [
            {
                "source_path": item.source_path.as_posix(),
                "destination": item.destination.as_posix(),
                "sha256": item.pin.sha256,
                "size_bytes": item.pin.size_bytes,
                "key": item.pin.key,
            }
            for item in contract.files
        ],
    }


def raw_cases(m: Any, work: Path) -> dict[str, Any]:
    """Read, resolve and refuse raw contracts with the given modules, below ``work``."""
    cases: dict[str, Any] = {}
    directory = work / "contracts"
    directory.mkdir(parents=True)
    paths: dict[str, Path] = {}
    for name, payload in RAW_CONTRACTS.items():
        paths[name] = directory / name
        paths[name].write_bytes(payload)
    read = {name: m.raw.read_raw_contract(path) for name, path in paths.items()}
    cases["read"] = {name: describe_raw(contract) for name, contract in read.items()}

    refused: dict[str, Any] = {}
    path = directory / "refused.json"
    for label, payload in raw_refusals().items():
        path.write_bytes(payload)
        refused[label] = outcome(lambda: describe_raw(m.raw.read_raw_contract(path)))
    cases["read refusals"] = refused

    def run(
        contracts: tuple[Any, ...],
        workspace: Path,
        cache: Path,
        *,
        mirror: RecordingMirror | None = None,
    ) -> dict[str, Any]:
        log: list[str] = [] if mirror is None else mirror.log
        log.clear()
        resolver = m.mirror.RawResolver(
            cache, mirror_factory=None if mirror is None else lambda: mirror
        )
        result = outcome(lambda: m.raw.resolve_raw_contracts(resolver, contracts, workspace))
        return {
            **result,
            "requests": list(log),
            "workspace": listing(workspace),
            "cache": listing(cache),
        }

    batch = (read["a.json"], read["b.json"], read["c.json"], read["d.json"])
    workspace = work / "workspace"
    workspace.mkdir()
    cache = work / "cache"
    recording = RecordingMirror([])
    cases["first"] = run(batch, workspace, cache, mirror=recording)
    cases["replay"] = run(batch, workspace, cache, mirror=recording)
    elsewhere = work / "elsewhere"
    elsewhere.mkdir()
    cases["from the cache"] = run(batch, elsewhere, cache)

    def contract(name: str, document: dict[str, object]) -> Any:
        path = directory / name
        path.write_bytes(pretty(document))
        return m.raw.read_raw_contract(path)

    a = read["a.json"]
    other_bytes = contract(
        "other.json",
        raw_document("article/data/example", [file_entry("raw/values.csv", "raw/n.txt", "notes")]),
    )
    other_size = contract(
        "size.json",
        raw_document("size", [file_entry("v.csv", "raw/values.csv", "values", bytes=30)]),
    )
    as_file = contract(
        "file.json", raw_document("article", [file_entry("data", "raw/values.csv", "values")])
    )
    in_cache = contract("cache.json", raw_document("cache/sha256", [VALUES]))
    by_case = contract(
        "case.json",
        raw_document(
            "article/data/example",
            [VALUES, file_entry("raw/Values.csv", "raw/values.csv", "values")],
        ),
    )
    values_key = f"sha256/{VALUES['sha256']}"
    failures: dict[str, Any] = {}
    batches: list[tuple[str, str | None, tuple[Any, ...], bool]] = [
        ("no contracts", None, (), True),
        ("no workspace", "missing", (a,), True),
        ("conflicting destinations", None, (a, other_bytes), True),
        ("conflicting byte counts", None, (a, other_size), True),
        ("destinations differing by case", None, (by_case,), True),
        ("a file and a directory", None, (as_file, a), True),
        ("a destination in the cache", "cache in workspace", (in_cache,), True),
        ("a directory at a destination", "directory", (a,), True),
        ("a file as an ancestor", "ancestor", (a,), True),
        ("a corrupt destination", "corrupt destination", (a,), True),
        ("a corrupt cache entry", "corrupt cache", (a,), True),
        ("a directory in the cache", "cache directory", (a,), True),
        ("offline", None, (a,), False),
        ("tampered bytes", "tampered", (a,), True),
        ("an announced length", "length", (a,), True),
        ("a missing object", "missing object", (a,), True),
    ]
    for label, prepare, contracts, use_mirror in batches:
        root = work / "failures" / label.replace(" ", "-")
        space = root / "workspace"
        space.mkdir(parents=True)
        store = space / "cache" if prepare == "cache in workspace" else root / "cache"
        log: list[str] = []
        stand_in = RecordingMirror(log) if use_mirror else None
        destination = space / "article/data/example/raw/values.csv"
        if prepare == "missing":
            space.rmdir()
        elif prepare == "directory":
            destination.mkdir(parents=True)
        elif prepare == "ancestor":
            (space / "article").write_bytes(b"x")
        elif prepare == "corrupt destination":
            destination.parent.mkdir(parents=True)
            destination.write_bytes(b"corrupt")
        elif prepare == "corrupt cache":
            (store / "sha256").mkdir(parents=True)
            (store / values_key).write_bytes(b"corrupt")
        elif prepare == "cache directory":
            (store / values_key).mkdir(parents=True)
        elif prepare == "tampered" and stand_in is not None:
            stand_in.served[values_key] = PAYLOADS["values"].upper()
        elif prepare == "length" and stand_in is not None:
            stand_in.lengths[values_key] = len(PAYLOADS["values"]) + 1
        elif prepare == "missing object" and stand_in is not None:
            del stand_in.objects[values_key]
        failures[label] = run(contracts, space, store, mirror=stand_in)
        if prepare == "corrupt destination":
            failures[label]["destination"] = destination.read_bytes().decode("ascii")
        if prepare == "corrupt cache":
            failures[label]["cache entry"] = (store / values_key).read_bytes().decode("ascii")
    cases["resolution refusals"] = failures
    return cases


def canonical_bytes(m: Any, document: object) -> bytes:
    payload: bytes = m.catalogue.canonical(document)
    return payload


def dependency(entry: Any, name: str, columns: list[str] | None = None) -> dict[str, object]:
    item: dict[str, object] = {
        "name": name,
        "dataset_id": entry.definition.dataset_id,
        "catalog_sha256": entry.catalog_sha256,
        "parquet_sha256": entry.parquet_sha256,
    }
    if columns is not None:
        item["columns"] = columns
    return item


def describe_article(contract: Any) -> dict[str, object]:
    return {
        "article_id": contract.article_id,
        "sha256": contract.sha256,
        "dependencies": [
            {
                "name": item.name,
                "dataset_id": item.pin.dataset_id,
                "catalog_sha256": item.pin.catalog_sha256,
                "parquet_sha256": item.pin.parquet_sha256,
                "columns": list(item.pin.columns),
            }
            for item in contract.dependencies
        ],
    }


def portable(report: dict[str, Any], root: Path) -> dict[str, Any]:
    """The report with each cached path relative to the cache root, its key order kept."""
    for item in report["datasets"].values():
        item["path"] = Path(item["path"]).relative_to(root).as_posix()
    return report


def article_cases(m: Any, fixture: Path, work: Path) -> dict[str, Any]:
    """Read, resolve and refuse article contracts against the archive fixture."""
    cases: dict[str, Any] = {}
    manifest = json.loads((fixture / "catalog" / "v1" / f"{IDENTITY}.json").read_bytes())
    candidates = tuple(
        m.catalogue.Candidate(
            table, fixture / "parquet" / "v1" / f"{table['parquet_sha256']}.parquet"
        )
        for table in manifest["tables"]
    )
    archive = m.LocalBlobStore(work / "archive")
    cases["published"] = m.catalogue.publish_catalogue(archive, manifest, candidates)[
        "catalog_sha256"
    ]
    cache = work / "curated"
    catalog = m.catalogue.DataCatalog(cache, store=archive)
    entries = {entry.definition.dataset_id: entry for entry in catalog.list()}
    pay = entries["ons-pay.geography_year"]
    yoy = entries["ons-pay.local_authority_yoy"]
    observations = entries["ons-pay.observations"]
    first = dependency(pay, "pay", ["pay_year", "median_area_weekly_pay_gbp"])
    one = {"schema_version": 1, "article_id": "wage-comparison", "datasets": [first]}
    three = {
        "schema_version": 1,
        "article_id": "ons-pay-example-2",
        "datasets": [
            dependency(observations, "observations"),
            dependency(yoy, "yoy", ["area_code", "pay_year", "yoy_nominal_pct"]),
            dependency(pay, "pay_all", []),
        ],
    }
    generic = {
        "schema_version": 1,
        "article_id": "generic",
        "datasets": [
            {
                "name": "example",
                "dataset_id": "example.observations",
                "catalog_sha256": "0" * 64,
                "parquet_sha256": "0" * 64,
                "columns": ["year", "anything"],
            }
        ],
    }
    hundred = {
        "schema_version": 1,
        "article_id": "a",
        "datasets": [dependency(pay, f"pay_{index}") for index in range(100)],
    }
    directory = work / "contracts"
    directory.mkdir()
    documents = {
        "one.json": canonical_bytes(m, one),
        "three.json": pretty(three),
        "generic.json": pretty(generic),
        "hundred.json": json.dumps(hundred).encode("utf-8"),
    }
    contracts: dict[str, Any] = {}
    for name, payload in documents.items():
        path = directory / name
        path.write_bytes(payload)
        contracts[name] = m.article.read_contract(path)
    cases["read"] = {name: describe_article(contract) for name, contract in contracts.items()}

    resolved: dict[str, Any] = {}
    for name in ("one.json", "three.json"):
        report = m.article.resolve_contract(catalog, contracts[name])
        resolved[name] = portable(report, catalog.cache_root)
    cases["resolve"] = resolved
    offline = m.catalogue.DataCatalog(cache)
    cases["resolve offline"] = {
        name: portable(m.article.resolve_contract(offline, contracts[name]), offline.cache_root)
        for name in ("one.json", "three.json")
    }
    cases["cache"] = listing(cache)

    def changed(index: int = 0, **changes: object) -> bytes:
        document = json.loads(json.dumps(one))
        document["datasets"][index].update(changes)
        return canonical_bytes(m, document)

    def top(**changes: object) -> bytes:
        document = dict(one)
        document.update(changes)
        return canonical_bytes(m, document)

    refusals: dict[str, bytes] = {
        "not JSON": b"{",
        "a list": b"[]",
        "no datasets key": canonical_bytes(m, {"schema_version": 1, "article_id": "a"}),
        "another key": top(title="Example"),
        "schema version true": top(schema_version=True),
        "schema version 2": top(schema_version=2),
        "schema version as text": top(schema_version="1"),
        "an uppercase article ID": top(article_id="Wage"),
        "a trailing hyphen": top(article_id="wage-"),
        "a numeric article ID": top(article_id=1),
        "no dependency": top(datasets=[]),
        "101 dependencies": top(
            datasets=[dict(first, name=f"pay_{index}") for index in range(101)]
        ),
        "datasets as an object": top(datasets={}),
        "a dependency as a string": top(datasets=["pay"]),
        "no Parquet pin": canonical_bytes(
            m,
            dict(
                one,
                datasets=[{key: value for key, value in first.items() if key != "parquet_sha256"}],
            ),
        ),
        "another dependency key": changed(path="x.parquet"),
        "an uppercase alias": changed(name="Pay"),
        "an alias starting with a digit": changed(name="1pay"),
        "a 65-character alias": changed(name="a" * 65),
        "a duplicate alias": top(datasets=[first, first]),
        "a numeric dataset ID": changed(dataset_id=1),
        "columns as text": changed(columns="pay_year"),
        "a numeric column": changed(columns=[1]),
        "a catalogue named latest": changed(catalog_sha256="latest"),
        "a short Parquet pin": changed(parquet_sha256="f" * 63),
        "an uppercase catalogue pin": changed(catalog_sha256="F" * 64),
        "a numeric Parquet pin": changed(parquet_sha256=1),
        "an invalid dataset ID": changed(dataset_id="ons-pay"),
        "a duplicate column": changed(columns=["pay_year", "pay_year"]),
        "an invalid column name": changed(columns=["pay year"]),
        "a column outside the model": changed(columns=["missing"]),
        "an unknown static dataset": changed(dataset_id="gdp-resilience.unknown"),
        "too large": b"{" + b" " * (1024 * 1024),
    }
    refused: dict[str, Any] = {}
    path = directory / "refused.json"
    for label, payload in refusals.items():
        path.write_bytes(payload)
        refused[label] = outcome(lambda: describe_article(m.article.read_contract(path)))
    refused["a directory"] = outcome(lambda: m.article.read_contract(directory))
    refused["a missing file"] = outcome(lambda: m.article.read_contract(directory / "missing"))
    cases["read refusals"] = refused

    def resolution(name: str, document: object, store: Any, root: Path) -> dict[str, Any]:
        path = directory / name
        path.write_bytes(canonical_bytes(m, document))
        reader = m.catalogue.DataCatalog(root, store=store)
        result = outcome(
            lambda: portable(
                m.article.resolve_contract(reader, m.article.read_contract(path)), reader.cache_root
            )
        )
        return {**result, "cache": listing(root)}

    failures: dict[str, Any] = {}
    failures["another table's Parquet pin"] = resolution(
        "differs.json",
        dict(one, datasets=[dict(first, parquet_sha256=yoy.parquet_sha256)]),
        archive,
        work / "failures" / "differs",
    )
    failures["an unknown catalogue"] = resolution(
        "unknown.json",
        dict(one, datasets=[dict(first, catalog_sha256="f" * 64)]),
        archive,
        work / "failures" / "unknown",
    )
    failures["no catalogue offline"] = resolution(
        "offline.json", one, None, work / "failures" / "offline"
    )
    manifest_only = work / "failures" / "manifest-only"
    m.catalogue.DataCatalog(manifest_only, store=archive).list()
    failures["no table offline"] = resolution("table.json", one, None, manifest_only)
    later = work / "failures" / "later"
    corrupt = later / "parquet" / "v1" / f"{yoy.parquet_sha256}.parquet"
    m.catalogue.DataCatalog(later, store=archive).list()
    corrupt.parent.mkdir(parents=True)
    corrupt.write_bytes(b"corrupt")
    failures["a corrupt cached table after a verified one"] = resolution(
        "later.json",
        dict(one, datasets=[first, dependency(yoy, "yoy")]),
        archive,
        later,
    )
    failures["a corrupt cached table after a verified one"]["corrupt"] = corrupt.read_text(
        encoding="ascii"
    )
    tampered = work / "failures" / "tampered-archive"
    tampered_archive = m.LocalBlobStore(tampered / "archive")
    m.catalogue.publish_catalogue(tampered_archive, manifest, candidates)
    (tampered / "archive" / "parquet" / "v1" / f"{pay.parquet_sha256}.parquet").write_bytes(
        b"tampered"
    )
    failures["a tampered archive"] = resolution(
        "tampered.json", one, tampered_archive, tampered / "cache"
    )
    cases["resolution refusals"] = failures
    return cases


def scenario(m: Any, fixture: Path, work: Path) -> dict[str, Any]:
    """Every frozen case, run with the modules in ``m`` (article, raw, catalogue, mirror and
    ``LocalBlobStore``) in the empty directory ``work``."""
    return {
        "raw": raw_cases(m, work / "raw"),
        "article": article_cases(m, fixture, work / "article"),
    }


# --- shared cases: end ---


def _text(document: object) -> str:
    return json.dumps(document, indent=2, ensure_ascii=False) + "\n"


@pytest.fixture(scope="module")
def ours(tmp_path_factory: pytest.TempPathFactory) -> dict[str, Any]:
    """The scenario run with access's contracts and the lakehouse below them, offline."""
    with network_guard():
        return scenario(MODULES, FIXTURE, tmp_path_factory.mktemp("scenario"))


@pytest.fixture(scope="module")
def frozen() -> dict[str, Any]:
    document: dict[str, Any] = json.loads(GOLDEN.read_text(encoding="utf-8"))
    return document


def test_the_golden_file_is_the_lab_s_result_as_written() -> None:
    text = GOLDEN.read_text(encoding="utf-8")
    assert _text(json.loads(text)) == text


@pytest.mark.parametrize(
    ("part", "case"),
    [
        ("raw", "read"),
        ("raw", "read refusals"),
        ("raw", "first"),
        ("raw", "replay"),
        ("raw", "from the cache"),
        ("raw", "resolution refusals"),
        ("article", "published"),
        ("article", "read"),
        ("article", "resolve"),
        ("article", "resolve offline"),
        ("article", "cache"),
        ("article", "read refusals"),
        ("article", "resolution refusals"),
    ],
)
def test_each_case_matches_the_lab(
    ours: dict[str, Any], frozen: dict[str, Any], part: str, case: str
) -> None:
    assert ours[part][case] == frozen[part][case]


def test_the_whole_result_matches_the_lab_with_its_key_order(
    ours: dict[str, Any], frozen: dict[str, Any]
) -> None:
    assert _text(ours) == _text(frozen)


def test_the_frozen_cases_cover_what_the_plan_names(frozen: dict[str, Any]) -> None:
    """``contract_sha256``, the batch report, and both article JSON documents are all frozen."""
    raw_read = frozen["raw"]["read"]
    assert {name: item["contract_sha256"] for name, item in raw_read.items()} == {
        name: hashlib.sha256(payload).hexdigest() for name, payload in RAW_CONTRACTS.items()
    }
    assert list(frozen["raw"]["first"]["value"]) == [
        "contracts",
        "unique_destinations",
        "workspace_reused",
        "r2_downloads",
        "cache_hits",
    ]
    article_read = frozen["article"]["read"]
    assert (
        article_read["one.json"]["sha256"]
        == frozen["article"]["resolve"]["one.json"]["contract_sha256"]
    )
    assert list(frozen["article"]["resolve"]["one.json"]) == [
        "article_id",
        "contract_sha256",
        "datasets",
    ]


# The URL check of contracts.raw and the registry transport's RegistryLocation.


def _raw_contract_url(tmp_path: Path, dataset: str, url: str) -> tuple[str, ...]:
    """Judge ``url`` as the one file of a canonical contract, as the A2 freeze ran the lab."""
    document = {
        "schema_version": 1,
        "dataset": dataset,
        "layer": "canonical",
        "repository": "DiogoRibeiro7/data",
        "commit": URL_COMMIT,
        "record": f"datasets/{dataset}/metadata.yaml",
        "target": "data",
        "files": [{"path": "file", "url": url, "sha256": "0" * 64, "bytes": 0}],
    }
    path = tmp_path / "contract.json"
    path.write_text(json.dumps(document), encoding="utf-8")
    try:
        contract = raw.read_raw_contract(path)
    except Exception as error:
        return ("refused", type(error).__name__)
    return ("accepted", contract.files[0].source_path.as_posix())


def _registry_accepts(url: str) -> bool:
    try:
        RegistryLocation.from_url(url)
    except RegistryRefused:
        return False
    return True


def test_contracts_raw_judges_every_registry_url_case_as_the_lab_did(tmp_path: Path) -> None:
    """The cases and the lab's verdicts are those A2 froze from the lab at the same commit."""
    ours = [_raw_contract_url(tmp_path, dataset, url) for dataset, url in URL_CASES]
    assert ours == FROZEN_URLS


EXTRA_STRICTER = (
    f"\x01{REGISTRY}/example/raw/values.csv",
    f"{REGISTRY}/example/raw/val\rues.csv",
    f"hTTpS{REGISTRY.removeprefix('https')}/example/raw/values.csv",
)
"""More of the same kinds: control characters and spaces before the URL and tabs, carriage
returns and line feeds inside it, which Python's URL parser removes, and the scheme in any case."""


def test_the_urls_contracts_raw_accepts_and_registry_location_refuses(tmp_path: Path) -> None:
    """A5 must refuse these with a clear error before any request, never fall back.

    Among the shared cases they are exactly A2's ``STRICTER`` list; ``EXTRA_STRICTER`` shows
    the same kinds beyond it.
    """
    accepted = [
        url
        for dataset, url in URL_CASES
        if _raw_contract_url(tmp_path, dataset, url)[0] == "accepted"
    ]
    assert {url for url in accepted if not _registry_accepts(url)} == set(STRICTER)
    for url in EXTRA_STRICTER:
        assert _raw_contract_url(tmp_path, "example", url) == (
            "accepted",
            "datasets/example/raw/values.csv",
        ), url
        assert not _registry_accepts(url), url
