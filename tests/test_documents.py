"""A9's reader of MongoDB serving copies and ``client.documents.find``, rule by rule.

The reader's registration and its target (``mongodb:reader`` only, connectors' MongoDB settings
from the environment, least privilege, the ``mongodb`` extra); :func:`read_documents` over
connectors' real ``MongoDocumentStore`` (a typed table published with connectors' ``publish``)
and over a source that answers what a test makes it answer, one rule at a time; and
``find``'s arguments, columns, policies and tokens. The server is the recording in-memory one of
:mod:`support.fake_mongo`; every test runs inside the network guard with nothing allowed.
"""

from __future__ import annotations

import base64
import copy
import json
import subprocess
import sys
import textwrap
from collections.abc import Callable, Iterator
from dataclasses import FrozenInstanceError, dataclass, field, replace
from datetime import date, datetime
from pathlib import Path
from typing import Any

import pytest
from data_platform_connectors.document.mongodb.settings import (
    DATABASE as DATABASE_SETTING,
)
from data_platform_connectors.document.mongodb.settings import (
    HOST,
    LEGACY_URI,
    PASSWORD,
    URI,
    USERNAME,
    MongoSettings,
    resolve_mongodb,
)
from data_platform_connectors.document.mongodb.store import MongoDocumentStore
from data_platform_connectors.document.publication import LEDGER, DocumentPlan, publish
from data_platform_core.config.providers import Capability
from data_platform_core.tables import SourceTable, canonical_sha256
from support.curated_archive import COUNTS, DATASETS, OBSERVATIONS, Published, build_archive
from support.document_archive import (
    DATABASE,
    LOCAL_SETTINGS,
    MONGODB_SETTINGS,
    PROVIDER,
    SECRETS,
    PlacedDocuments,
    clock,
    documents_location,
    placed_documents,
    publish_documents,
    target_environment,
)
from support.fake_mongo import READS, OperationFailure, Server, use_driver
from support.network_guard import NetworkGuard, network_guard
from support.placed_archive import P1, isolated_providers

from data_platform_access.cache import CacheConfig
from data_platform_access.client import ArchiveLocation, DataClient
from data_platform_access.documents import (
    MAX_LIMIT,
    READER,
    DocumentPage,
    Documents,
    MongoRowReader,
    mongodb_reader,
    read_documents,
)
from data_platform_access.errors import (
    AccessError,
    PolicyRefused,
    ResolutionError,
    VerificationFailed,
)
from data_platform_access.placements import Location
from data_platform_access.router import Health, Router
from data_platform_access.serving import RowReader, ServingTable
from data_platform_access.targets import (
    TargetError,
    TargetRefused,
    Targets,
    TargetSetting,
    reader_for,
    target_variable,
)

VARIABLE = target_variable(PROVIDER)
SETTINGS = resolve_mongodb(environ=dict(MONGODB_SETTINGS))
TYPED = SourceTable(
    dataset_id="example.typed",
    name="typed",
    columns=(
        ("id", "BIGINT"),
        ("name", "VARCHAR"),
        ("day", "DATE"),
        ("at", "TIMESTAMP"),
        ("flag", "BOOLEAN"),
        ("value", "DOUBLE"),
        ("small", "SMALLINT"),
    ),
    keys=("id",),
    catalog_sha256="c" * 64,
    parquet_sha256="d" * 64,
    rows=(
        (1, "one", date(2026, 1, 2), datetime(2026, 1, 2, 3, 4, 5), True, 1.5, 7),
        (2, None, None, None, None, None, None),
        (
            3,
            "three",
            date(2026, 12, 31),
            datetime(2026, 12, 31, 23, 59, 59, 123000),
            False,
            -0.25,
            -3,
        ),
    ),
)
"""A table of every type with a document form, and NULLs, published as documents."""


@pytest.fixture(autouse=True)
def _offline() -> Iterator[NetworkGuard]:
    with network_guard() as guard:
        yield guard
    assert guard.blocked == []


@pytest.fixture
def server(monkeypatch: pytest.MonkeyPatch) -> Server:
    server = Server()
    use_driver(monkeypatch, server)
    return server


def _setting(kind: str = "mongodb", argument: str = "reader") -> TargetSetting:
    return TargetSetting(PROVIDER, VARIABLE, kind, argument)


def _hidden(error: BaseException, *values: str) -> None:
    text = f"{error} {error!r} {getattr(error, 'settings', '')}"
    for secret in (*SECRETS, *values):
        assert secret not in text, text


# The reader and its target ------------------------------------------------------------------


def test_the_reader_of_mongodb_documents_is_registered_with_the_document_store_capability() -> None:
    assert reader_for("mongodb", "documents") is READER
    assert (READER.capability, READER.factory) == (Capability.DOCUMENT_STORE, mongodb_reader)


@pytest.mark.parametrize(
    ("kind", "argument"),
    [
        ("mongodb", "writer"),
        ("mongodb", "admin"),
        ("mongodb", "reader:example"),
        ("mongodb", "mongodb://example-reader:example-password@localhost:27017/"),
        ("local", "reader"),
        ("s3", "reader"),
    ],
)
def test_a_target_other_than_mongodb_reader_is_refused_naming_its_setting_only(
    server: Server, kind: str, argument: str
) -> None:
    with pytest.raises(TargetError) as raised:
        mongodb_reader(_setting(kind, argument), MONGODB_SETTINGS, False)
    assert type(raised.value) is TargetError
    assert raised.value.settings == (VARIABLE,)
    assert "mongodb:reader" in str(raised.value)
    _hidden(raised.value)
    assert server.calls == [] and server.uris == []


@pytest.mark.parametrize(
    ("environ", "names"),
    [
        ({}, (HOST, USERNAME, PASSWORD, DATABASE_SETTING)),
        ({key: value for key, value in MONGODB_SETTINGS.items() if key != PASSWORD}, (PASSWORD,)),
        ({**MONGODB_SETTINGS, HOST: "db.example.invalid"}, (HOST,)),
        ({**MONGODB_SETTINGS, DATABASE_SETTING: "admin"}, (DATABASE_SETTING,)),
        # No legacy name, and no settings file: only the client's environment is read.
        ({**LOCAL_SETTINGS, LEGACY_URI: "mongodb://localhost:27017/example_db"}, (LEGACY_URI,)),
    ],
)
def test_unusable_settings_are_a_target_error_naming_them_and_never_their_values(
    server: Server, environ: dict[str, str], names: tuple[str, ...]
) -> None:
    with pytest.raises(TargetError) as raised:
        mongodb_reader(_setting(), environ, False)
    assert raised.value.settings[0] == VARIABLE
    assert set(names) <= set(raised.value.settings)
    _hidden(raised.value, "db.example.invalid")
    assert server.calls == []


def test_least_privilege_is_false_with_a_database_user_and_none_without_one(
    server: Server,
) -> None:
    with_user = mongodb_reader(_setting(), MONGODB_SETTINGS, False)
    without = mongodb_reader(_setting(), LOCAL_SETTINGS, True)
    assert (with_user.provider_id, with_user.least_privilege) == (PROVIDER, False)
    assert (without.provider_id, without.least_privilege) == (PROVIDER, None)
    for reader in (with_user, without):
        assert isinstance(reader, RowReader) and isinstance(reader.settings, MongoSettings)
        for secret in SECRETS:
            assert secret not in repr(reader)
    with pytest.raises(FrozenInstanceError):
        with_user.least_privilege = True  # type: ignore[misc]
    assert server.calls == []  # building a reader requests nothing


@pytest.mark.parametrize(
    ("environ", "named"),
    [
        (MONGODB_SETTINGS, USERNAME),
        (
            {
                URI: "mongodb://example-reader:example-password@localhost:27017/",
                DATABASE_SETTING: DATABASE,
            },
            URI,
        ),
    ],
)
def test_required_least_privilege_refuses_connectors_one_database_user(
    server: Server, environ: dict[str, str], named: str
) -> None:
    with pytest.raises(TargetRefused) as raised:
        mongodb_reader(_setting(), environ, True)
    assert raised.value.settings == (named,)
    _hidden(raised.value)
    assert server.calls == []


def test_without_pymongo_a_reader_is_refused_naming_the_extra(
    server: Server, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(sys.modules, "pymongo", None)  # as if the extra were not installed
    # A TargetError, as every serving reader reports a missing driver (A8's PyMySQL, A10a's
    # DuckDB): the client reports an unusable target, which preferred moves on from.
    with pytest.raises(TargetError, match=r"needs PyMongo.*its mongodb extra") as raised:
        mongodb_reader(_setting(), MONGODB_SETTINGS, False)
    assert type(raised.value) is TargetError
    assert "data-platform-access[mongodb]" in str(raised.value)
    _hidden(raised.value)
    assert server.calls == []
    # The target is checked first: a wrong one is still named as such.
    with pytest.raises(TargetError):
        mongodb_reader(_setting("mongodb", "writer"), MONGODB_SETTINGS, False)


def _python(script: str, *arguments: str) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, "-c", textwrap.dedent(script), *arguments],
        capture_output=True,
        text=True,
        check=False,
    )


def test_importing_the_module_and_the_client_property_loads_no_driver(tmp_path: Path) -> None:
    result = _python(
        """
        import sys
        from pathlib import Path
        from data_platform_access.cache import CacheConfig
        from data_platform_access.client import DataClient
        root = Path(sys.argv[1])
        client = DataClient(cache=CacheConfig(raw_dir=root / "raw", curated_dir=root / "curated"))
        assert type(client.documents).__module__ == "data_platform_access.documents"
        loaded = {name.split(".")[0] for name in sys.modules}
        assert not loaded & {"pymongo", "bson", "gridfs", "dns"}, sorted(loaded)
        """,
        str(tmp_path),
    )
    assert result.returncode == 0, result.stderr


def test_without_the_extra_the_module_imports_registers_and_names_the_extra() -> None:
    result = _python(
        """
        import sys
        sys.modules["pymongo"] = None  # as if the mongodb extra were not installed
        from data_platform_access.documents import READER, mongodb_reader
        from data_platform_access.targets import TargetError, TargetSetting, reader_for
        assert reader_for("mongodb", "documents") is READER
        variable = "DATA_PLATFORM_TARGET_EXAMPLE_DOCS"
        setting = TargetSetting("example-docs", variable, "mongodb", "reader")
        try:
            mongodb_reader(setting, {}, False)
        except TargetError as error:
            assert "data-platform-access[mongodb]" in str(error), error
        else:
            raise AssertionError("no TargetError")
        """
    )
    assert result.returncode == 0, result.stderr


# read_documents over connectors' store ------------------------------------------------------


@dataclass(frozen=True)
class Typed:
    plan: DocumentPlan
    table: ServingTable
    location: Location


@pytest.fixture
def typed(server: Server) -> Typed:
    """:data:`TYPED` published into ``server`` with connectors' ``publish``."""
    plan = DocumentPlan.build(TYPED)
    with (
        MongoDocumentStore(SETTINGS, driver=server.driver()) as writer,
        MongoDocumentStore(SETTINGS, driver=server.driver()) as reader,
    ):
        assert publish(plan, writer, reader, clock=clock).status == "published"
    server.calls.clear()
    table = ServingTable(
        dataset_id=TYPED.dataset_id,
        parquet_sha256=TYPED.parquet_sha256,
        content_sha256=plan.content_sha256,
        columns=TYPED.columns,
        rows=len(TYPED.rows),
        size_bytes=1,
        keys=TYPED.keys,
        catalog_sha256=TYPED.catalog_sha256,
    )
    return Typed(plan, table, documents_location(PROVIDER, plan.content_sha256))


def test_dates_timestamps_booleans_and_nulls_read_back_as_the_published_rows(
    server: Server, typed: Typed
) -> None:
    with MongoDocumentStore(SETTINGS, driver=server.driver()) as store:
        names, rows = read_documents(store, typed.location, typed.table)
    assert names == TYPED.column_names
    assert sorted(rows, key=lambda row: str(row[0])) == list(TYPED.rows)
    assert canonical_sha256(names, rows) == typed.plan.content_sha256
    # The ledger entry of exactly this pin, the validator, the count, then count + 1 documents.
    collection = typed.plan.collection
    assert server.calls == [
        ("connect", "", "{}"),
        (
            "find_one",
            LEDGER,
            json.dumps({"filter": {"_id": typed.plan.ledger_id}, "projection": None}),
        ),
        ("list_collections", collection, json.dumps({"filter": {"name": collection}})),
        ("count_documents", collection, json.dumps({"filter": {}})),
        ("find", collection, json.dumps({"filter": {}, "projection": None})),
        ("limit", collection, json.dumps({"limit": 4})),
        ("close", "", "{}"),
    ]
    assert server.operations() <= READS


@dataclass
class Source:
    """A :class:`~data_platform_access.documents.DocumentSource` that answers what it holds."""

    entry: Any
    schema: Any
    counted: Any
    documents: Any
    schema_enforcement: str = "server"
    calls: list[str] = field(default_factory=list)

    def ledger_get(self, identifier: str) -> Any:
        self.calls.append(f"ledger_get {identifier}")
        return self.entry

    def validator(self, name: str) -> Any:
        self.calls.append(f"validator {name}")
        return self.schema

    def count(self, name: str) -> Any:
        self.calls.append(f"count {name}")
        return self.counted

    def read_all(self, name: str, limit: int) -> Any:
        self.calls.append(f"read_all {name} {limit}")
        return self.documents


@pytest.fixture
def source(server: Server, typed: Typed) -> Source:
    """What connectors' store returned for :data:`TYPED`, held to be changed one rule at a time."""
    plan = typed.plan
    with MongoDocumentStore(SETTINGS, driver=server.driver()) as store:
        return Source(
            copy.deepcopy(store.ledger_get(plan.ledger_id)),
            copy.deepcopy(store.validator(plan.collection)),
            store.count(plan.collection),
            store.read_all(plan.collection, 10),
        )


def _calls(typed: Typed, steps: int) -> list[str]:
    collection = typed.plan.collection
    return [
        f"ledger_get {typed.plan.ledger_id}",
        f"validator {collection}",
        f"count {collection}",
        f"read_all {collection} 4",
    ][:steps]


def test_a_source_that_answers_as_connectors_store_does_reads_the_rows(
    source: Source, typed: Typed
) -> None:
    names, rows = read_documents(source, typed.location, typed.table)
    assert canonical_sha256(names, rows) == typed.plan.content_sha256
    assert source.calls == _calls(typed, 4)


def _set(name: str, value: object) -> Callable[[Source], None]:
    return lambda source: source.entry.__setitem__(name, value)


def _drop(name: str) -> Callable[[Source], None]:
    return lambda source: source.entry.pop(name)


def _document(index: int, **changes: object) -> Callable[[Source], None]:
    return lambda source: source.documents[index].update(changes)


def _client_enforced(source: Source) -> None:
    """A store that enforces the contract itself, which records another one."""
    source.schema_enforcement = "client"
    source.schema["required"] = ["_id"]


Change = Callable[[Source], None]
REFUSED: list[tuple[str, Change, str, int]] = [
    # The ledger entry: refused before the collection is named, let alone read. (No entry at
    # all is not resolved: test_no_ledger_entry_for_the_pin_is_not_resolved_and_nothing_else_read.)
    (
        "not a mapping",
        lambda source: setattr(source, "entry", ["_id"]),
        "not the one of the pin",
        1,
    ),
    ("another pin", _set("_id", f"example.typed@{'e' * 64}"), "not the one of the pin", 1),
    ("another dataset", _set("dataset_id", "example.other"), "another dataset_id", 1),
    ("another parquet", _set("parquet_sha256", "e" * 64), "another parquet_sha256", 1),
    ("other content", _set("content_sha256", "0" * 64), "records other content", 1),
    ("no content", _drop("content_sha256"), "records other content", 1),
    ("another base", _set("catalog_sha256", "e" * 64), "another base catalogue", 1),
    ("count text", _set("documents", "3"), "records no document count", 1),
    ("count bool", _set("documents", True), "records no document count", 1),
    ("count negative", _set("documents", -1), "records no document count", 1),
    ("another count", _set("documents", 4), "records 4 document(s) where the table declares 3", 1),
    ("no collection", _drop("collection"), "names no collection", 1),
    ("empty collection", _set("collection", ""), "names no collection", 1),
    ("path collection", _set("collection", "typed.dddd"), "names no collection", 1),
    ("operator collection", _set("collection", "$where"), "names no collection", 1),
    ("ledger collection", _set("collection", LEDGER), "names no collection", 1),
    ("long collection", _set("collection", "t" * 121), "names no collection", 1),
    ("number collection", _set("collection", 7), "names no collection", 1),
    # The validator: before the count.
    ("no validator", lambda source: setattr(source, "schema", None), "validator of its", 2),
    ("validator list", lambda source: setattr(source, "schema", []), "validator of its", 2),
    (
        "another validator",
        lambda source: source.schema["properties"].__setitem__("small", {"bsonType": "long"}),
        "validator of its collection differs",
        2,
    ),
    (
        "open validator",
        lambda source: source.schema.__setitem__("additionalProperties", True),
        "validator of its collection differs",
        2,
    ),
    ("client enforcement", _client_enforced, "recorded contract of its collection differs", 2),
    # The count: before any document is read.
    ("count of text", lambda source: setattr(source, "counted", "3"), "count is not a count", 3),
    ("count of none", lambda source: setattr(source, "counted", None), "count is not a count", 3),
    ("extra document", lambda source: setattr(source, "counted", 4), "holds 4 document(s)", 3),
    ("missing document", lambda source: setattr(source, "counted", 2), "holds 2 document(s)", 3),
    # The documents: one more than counted is asked for.
    (
        "more than counted",
        lambda source: source.documents.append(dict(source.documents[0])),
        "4 document(s) were read where 3 were counted",
        4,
    ),
    (
        "fewer than counted",
        lambda source: source.documents.pop(),
        "2 document(s) were read where 3 were counted",
        4,
    ),
    (
        "not a list",
        lambda source: setattr(source, "documents", tuple(source.documents)),
        "no list of document(s) were read",
        4,
    ),
    (
        "not a document",
        lambda source: source.documents.__setitem__(1, ["_id"]),
        "document 2 is not a document",
        4,
    ),
    ("extra field", _document(0, extra=1), "document 1 is not a document of the table's", 4),
    ("another _id", _document(2, _id="[99]"), "document 3 is not a document of the table's", 4),
    (
        "missing field",
        lambda source: source.documents[0].pop("small"),
        "document 1 is not a document of the table's contract (PublicationError)",
        4,
    ),
]


@pytest.mark.parametrize(
    ("change", "reason", "steps"),
    [case[1:] for case in REFUSED],
    ids=[case[0] for case in REFUSED],
)
def test_a_source_that_differs_from_its_publication_is_refused_at_the_first_difference(
    source: Source, typed: Typed, change: Change, reason: str, steps: int
) -> None:
    change(source)
    with pytest.raises(VerificationFailed) as raised:
        read_documents(source, typed.location, typed.table)
    error = raised.value
    assert reason in str(error), str(error)
    assert str(error).startswith(f"The documents at {typed.location.label} do not verify")
    assert error.locations == (typed.location.label,)
    assert source.calls == _calls(typed, steps)
    if steps < 4:
        assert "no document was read" in str(error)
    _hidden(error, typed.plan.collection)


def test_no_ledger_entry_for_the_pin_is_not_resolved_and_nothing_else_read(
    source: Source, typed: Typed
) -> None:
    source.entry = None
    with pytest.raises(ResolutionError, match="records no accepted publication") as raised:
        read_documents(source, typed.location, typed.table)
    error, table = raised.value, typed.table
    assert type(error) is ResolutionError
    assert str(error).startswith(f"The documents at {typed.location.label} cannot be located")
    assert f"of {table.dataset_id} at Parquet SHA-256 {table.parquet_sha256}" in str(error)
    assert "no other entry, collection or version is read; no document was read." in str(error)
    assert error.locations == (typed.location.label,)
    assert source.calls == _calls(typed, 1)
    _hidden(error, typed.plan.collection, LEDGER)


@pytest.mark.parametrize(
    "change",
    [
        _set("catalog_sha256", None),
        _drop("catalog_sha256"),
        _drop("documents"),
        _drop("dataset_id"),
        _drop("parquet_sha256"),
        lambda source: setattr(source, "schema_enforcement", "client"),
    ],
    ids=["no base", "base dropped", "no count", "no dataset", "no parquet", "client enforcement"],
)
def test_what_a_ledger_need_not_record_is_not_required(
    source: Source, typed: Typed, change: Change
) -> None:
    change(source)
    names, rows = read_documents(source, typed.location, typed.table)
    assert canonical_sha256(names, rows) == typed.plan.content_sha256


def test_a_count_over_the_limit_is_refused_by_policy_before_any_document_is_read(
    source: Source, typed: Typed
) -> None:
    with pytest.raises(PolicyRefused, match="Its ledger records 3 documents") as raised:
        read_documents(source, typed.location, typed.table, max_rows=2)
    assert raised.value.locations == (typed.location.label,)
    assert source.calls == _calls(typed, 1)
    source.calls.clear()
    del source.entry["documents"]
    with pytest.raises(PolicyRefused, match="Its collection holds 3 documents"):
        read_documents(source, typed.location, typed.table, max_rows=2)
    assert source.calls == _calls(typed, 3)


@pytest.mark.parametrize(
    "change",
    [
        {"keys": ()},
        {"columns": (*TYPED.columns[:-1], ("small", "BLOB"))},
        {"columns": (("_id", "VARCHAR"), *TYPED.columns[1:])},
    ],
    ids=["no key", "unmapped type", "reserved name"],
)
def test_a_table_without_a_document_form_is_not_resolved_and_nothing_is_read(
    source: Source, typed: Typed, change: dict[str, Any]
) -> None:
    with pytest.raises(ResolutionError) as raised:
        read_documents(source, typed.location, replace(typed.table, **change))
    assert raised.value.locations == (typed.location.label,)
    assert source.calls == []


@pytest.mark.parametrize("keys", [TYPED.keys, ()], ids=["with its key", "without a key"])
def test_a_table_that_names_no_base_catalogue_is_refused_before_anything_is_read(
    server: Server, source: Source, typed: Typed, keys: tuple[str, ...]
) -> None:
    # As every serving reader refuses it (A8, A10a): VerificationFailed, not ResolutionError,
    # before the ledger is asked for anything. Through the client, ServingTable.of always sets it.
    unknown = replace(typed.table, catalog_sha256=None, keys=keys)
    with pytest.raises(VerificationFailed) as raised:
        read_documents(source, typed.location, unknown)
    error = raised.value
    assert str(error).startswith(f"The documents at {typed.location.label} do not verify")
    assert "the table names no base catalogue, so the ledger's catalogue cannot be checked" in (
        str(error)
    )
    assert "nothing was read" in str(error)
    assert error.locations == (typed.location.label,)
    assert source.calls == []
    _hidden(error, typed.plan.collection)
    # The registered reader over the server: no connection, no ledger query, no call at all.
    server.calls.clear()
    reader = mongodb_reader(_setting(), MONGODB_SETTINGS, False)
    with pytest.raises(VerificationFailed, match="names no base catalogue"):
        reader.read_rows(_setting(), typed.location, unknown)
    assert server.calls == []
    # The same reader connects and asks the ledger first when the table names its catalogue.
    reader.read_rows(_setting(), typed.location, typed.table)
    assert [name for name, _, _ in server.calls[:2]] == ["connect", "find_one"]


# find: arguments, columns and policies -------------------------------------------------------


@pytest.fixture(scope="module")
def base(tmp_path_factory: pytest.TempPathFactory) -> Published:
    root = tmp_path_factory.mktemp("documents")
    return build_archive(root / "work", root / "archive")


@dataclass
class Placed:
    placed: PlacedDocuments
    server: Server
    environ: dict[str, str]

    @property
    def version(self) -> str:
        return self.placed.version


@pytest.fixture
def placed(
    base: Published, tmp_path: Path, monkeypatch: pytest.MonkeyPatch, server: Server
) -> Placed:
    isolated_providers(monkeypatch)
    placed = placed_documents(base, tmp_path / "providers", publish_documents(base, server))
    server.calls.clear()
    return Placed(placed, server, target_environment(placed))


def _client(
    root: Path,
    placed: Placed,
    *,
    environ: dict[str, str] | None = None,
    healthy: bool = False,
    require_least_privilege: bool = False,
) -> DataClient:
    targets = Targets(placed.environ if environ is None else environ)
    return DataClient(
        cache=CacheConfig(raw_dir=root / "raw", curated_dir=root / "curated"),
        archive=ArchiveLocation.local(placed.placed.base.archive),
        router=Router(targets, health={PROVIDER: Health.HEALTHY} if healthy else {}),
        require_least_privilege=require_least_privilege,
    )


def _opened(monkeypatch: pytest.MonkeyPatch) -> list[str]:
    """Record the provider of every target built."""
    opened: list[str] = []
    open_target = Targets.open

    def recording(
        self: Targets, location: Location, *, require_least_privilege: bool = False
    ) -> object:
        opened.append(location.provider_id)
        return open_target(self, location, require_least_privilege=require_least_privilege)

    monkeypatch.setattr(Targets, "open", recording)
    return opened


def _token(**value: object) -> str:
    text = json.dumps(value, separators=(",", ":"))
    return base64.urlsafe_b64encode(text.encode("ascii")).rstrip(b"=").decode("ascii")


ARGUMENTS: list[tuple[str, dict[str, Any], type[Exception], str]] = [
    ("operator key", {"filter": {"$where": "1"}}, ValueError, "query operator"),
    ("path key", {"filter": {"region.name": "north"}}, ValueError, "query operator"),
    ("operator value", {"filter": {"count": {"$gt": 1}}}, TypeError, "no query operators"),
    ("list value", {"filter": {"region": ["north"]}}, TypeError, "no query operators"),
    ("none value", {"filter": {"region": None}}, TypeError, "never None"),
    ("filter triples", {"filter": [("region", "==", "north")]}, TypeError, "mapping"),
    ("number key", {"filter": {1: "north"}}, TypeError, "column name"),
    ("operator field", {"projection": ["$id"]}, ValueError, "query operator"),
    ("path field", {"projection": ["region.name"]}, ValueError, "query operator"),
    ("text projection", {"projection": "count"}, TypeError, "sequence"),
    ("no limit", {"limit": 0}, ValueError, f"from 1 to {MAX_LIMIT}"),
    ("over limit", {"limit": MAX_LIMIT + 1}, ValueError, "from 1 to"),
    ("bool limit", {"limit": True}, ValueError, "from 1 to"),
    ("float limit", {"limit": 2.0}, ValueError, "from 1 to"),
    ("empty token", {"page_token": ""}, ValueError, "previous page"),
    ("token syntax", {"page_token": "a+b/c="}, ValueError, "previous page"),
    ("long token", {"page_token": "a" * 257}, ValueError, "previous page"),
    ("token text", {"page_token": "bm90IGpzb24"}, ValueError, "previous page"),
    (
        "token keys",
        {"page_token": _token(offset=1, query="0" * 64, host="x")},
        ValueError,
        "previous",
    ),
    ("token offset", {"page_token": _token(offset=0, query="0" * 64)}, ValueError, "previous"),
    (
        "token text offset",
        {"page_token": _token(offset="1", query="0" * 64)},
        ValueError,
        "previous",
    ),
    ("token query", {"page_token": _token(offset=1, query="x")}, ValueError, "previous page"),
    (
        "another query",
        {"page_token": _token(offset=1, query="0" * 64)},
        ValueError,
        "another query",
    ),
]


@pytest.mark.parametrize(
    ("query", "error", "match"),
    [case[1:] for case in ARGUMENTS],
    ids=[case[0] for case in ARGUMENTS],
)
def test_arguments_are_refused_before_anything_is_read(
    tmp_path: Path,
    placed: Placed,
    monkeypatch: pytest.MonkeyPatch,
    query: dict[str, Any],
    error: type[Exception],
    match: str,
) -> None:
    opened = _opened(monkeypatch)
    client = _client(tmp_path, placed)
    with pytest.raises(error, match=match):
        client.documents.find(
            COUNTS, version=placed.version, policy="remote", provider=PROVIDER, **query
        )
    assert opened == [] and placed.server.calls == []
    assert not any((tmp_path / "curated").rglob("*.json"))  # not even the catalogue


@pytest.mark.parametrize(
    "query", [{"filter": {"colour": "red"}}, {"projection": ["count", "colour"]}]
)
def test_an_undeclared_column_is_refused_before_the_table_is_read(
    tmp_path: Path, placed: Placed, monkeypatch: pytest.MonkeyPatch, query: dict[str, Any]
) -> None:
    opened = _opened(monkeypatch)
    client = _client(tmp_path, placed)
    with pytest.raises(ResolutionError, match="has no column 'colour'") as raised:
        client.documents.find(
            COUNTS, version=placed.version, policy="remote", provider=PROVIDER, **query
        )
    assert raised.value.policy == "remote"
    assert opened == [] and placed.server.calls == []


def _all(client: DataClient, dataset: str, version: str, **query: Any) -> DocumentPage:
    page = client.documents.find(dataset, version=version, limit=MAX_LIMIT, **query).value
    assert page.next_page_token is None
    return page


@pytest.mark.parametrize("dataset", DATASETS)
def test_the_canonical_parquet_and_the_serving_copy_give_the_same_documents(
    tmp_path: Path, placed: Placed, monkeypatch: pytest.MonkeyPatch, dataset: str
) -> None:
    opened = _opened(monkeypatch)
    base = placed.placed.base
    remote = _client(tmp_path / "remote", placed)
    served = _all(remote, dataset, placed.version, policy="remote", provider=PROVIDER)
    assert opened == [PROVIDER]
    assert served.total == len(placed.placed.plans[dataset].documents)
    opened.clear()
    # A v2 identity: the base catalogue's Parquet, through the archive; no target at all.
    client = _client(tmp_path / "base", placed)
    assert _all(client, dataset, base.catalog_sha256, policy="canonical") == served
    assert _all(client, dataset, base.catalog_sha256, policy="offline") == served
    assert opened == []
    # The placement catalogue under canonical: P1's Parquet, never the serving copy.
    client = _client(tmp_path / "canonical", placed)
    assert _all(client, dataset, placed.version, policy="canonical") == served
    assert opened == [P1]
    # Offline: the cache only, and no target is built.
    assert _all(client, dataset, placed.version, policy="offline") == served
    assert opened == [P1]
    assert [call for call in placed.server.calls if call[0] == "find"] == [
        ("find", placed.placed.plans[dataset].collection, '{"filter": {}, "projection": null}')
    ]


def test_documents_come_in_key_order_whatever_order_the_store_returns(
    tmp_path: Path, placed: Placed
) -> None:
    for plan in placed.placed.plans.values():
        stored = placed.server.documents(DATABASE, plan.collection)
        reordered = dict(reversed(list(stored.items())))
        stored.clear()
        stored.update(reordered)
    remote = _client(tmp_path / "remote", placed)
    canonical = _client(tmp_path / "canonical", placed)
    for dataset in DATASETS:
        served = _all(remote, dataset, placed.version, policy="remote", provider=PROVIDER)
        keys = [json.loads(str(document["_id"])) for document in served.documents]
        assert keys == sorted(keys) and len(keys) > 1
        assert served == _all(canonical, dataset, placed.version, policy="canonical")


def test_a_filter_matches_declared_values_by_equality(tmp_path: Path, placed: Placed) -> None:
    client = _client(tmp_path, placed)
    every = _all(client, COUNTS, placed.version, policy="remote", provider=PROVIDER).documents
    for value in {document["year"] for document in every}:
        found = _all(
            client,
            COUNTS,
            placed.version,
            policy="remote",
            provider=PROVIDER,
            filter={"year": value},
        )
        assert list(found.documents) == [doc for doc in every if doc["year"] == value]
        assert found.total == len(found.documents)
    nothing = client.documents.find(
        COUNTS,
        version=placed.version,
        filter={"region": "nowhere"},
        policy="remote",
        provider=PROVIDER,
    ).value
    assert nothing == DocumentPage((), None, 0)


def test_a_token_past_the_last_document_is_refused(tmp_path: Path, placed: Placed) -> None:
    client = _client(tmp_path, placed)
    page = client.documents.find(
        COUNTS, version=placed.version, limit=1, policy="remote", provider=PROVIDER
    )
    token = page.value.next_page_token
    assert token is not None
    value = json.loads(base64.urlsafe_b64decode(token + "=" * (-len(token) % 4)))
    with pytest.raises(ValueError, match="past the last document"):
        client.documents.find(
            COUNTS,
            version=placed.version,
            limit=1,
            page_token=_token(offset=99, query=value["query"]),
            policy="remote",
            provider=PROVIDER,
        )


def test_required_least_privilege_refuses_the_serving_copy_before_anything_is_requested(
    tmp_path: Path, placed: Placed
) -> None:
    client = _client(tmp_path / "user", placed, require_least_privilege=True)
    with pytest.raises(PolicyRefused) as raised:
        client.documents.find(COUNTS, version=placed.version, policy="remote", provider=PROVIDER)
    assert raised.value.policy == "remote"
    assert f"location {PROVIDER}" in str(raised.value) and USERNAME in str(raised.value)
    _hidden(raised.value)
    assert placed.server.calls == []
    # Without a database user (a local deployment), there is no broader credential to refuse.
    local = {
        **{key: value for key, value in placed.environ.items() if key not in MONGODB_SETTINGS},
        **LOCAL_SETTINGS,
    }
    client = _client(tmp_path / "local", placed, environ=local, require_least_privilege=True)
    result = client.documents.find(
        COUNTS, version=placed.version, policy="remote", provider=PROVIDER
    )
    assert result.records[0].least_privilege is None and result.records[0].provider_id == PROVIDER


def test_a_store_error_is_not_resolved_and_preferred_moves_on(
    tmp_path: Path, placed: Placed
) -> None:
    placed.server.fail = OperationFailure(
        "example-reader at example-cluster.example.mongodb.net refused (example_db)", 13
    )
    with pytest.raises(ResolutionError) as raised:
        _client(tmp_path / "remote", placed).documents.find(
            COUNTS, version=placed.version, policy="remote", provider=PROVIDER
        )
    assert raised.value.policy == "remote"
    _hidden(raised.value)
    result = _client(tmp_path / "preferred", placed, healthy=True).documents.find(
        COUNTS, version=placed.version, policy="preferred"
    )
    assert result.records[0].provider_id == P1


def test_a_ledger_entry_for_another_parquet_pin_is_never_used(
    tmp_path: Path, placed: Placed
) -> None:
    plan = placed.placed.plans[COUNTS]
    other = f"{COUNTS}@{'f' * 64}"
    ledger = placed.server.documents(DATABASE, LEDGER)
    ledger[other] = {**ledger.pop(plan.ledger_id), "_id": other, "parquet_sha256": "f" * 64}

    def only_the_pin_was_asked() -> None:
        calls = placed.server.calls
        session = [(name, collection) for name, collection, _ in calls]
        assert session == [("connect", ""), ("find_one", LEDGER), ("close", "")], session
        assert plan.ledger_id in calls[1][2] and other not in calls[1][2]
        assert placed.server.writes() == []

    with pytest.raises(ResolutionError, match="records no accepted publication") as raised:
        _client(tmp_path / "remote", placed).documents.find(
            COUNTS, version=placed.version, policy="remote", provider=PROVIDER
        )
    assert type(raised.value) is ResolutionError
    assert raised.value.locations[-1] == f"location {PROVIDER} (serving, mongodb/documents)"
    _hidden(raised.value, plan.collection, LEDGER)
    # Only the pin's ledger entry was asked for: no other entry, collection or version.
    only_the_pin_was_asked()
    # Preferred moves on to the canonical Parquet, never to the other entry or another version.
    placed.server.calls.clear()
    preferred = _client(tmp_path / "preferred", placed, healthy=True)
    result = preferred.documents.find(COUNTS, version=placed.version, policy="preferred")
    (record,) = result.records
    assert (record.provider_id, record.role, record.policy) == (P1, "canonical", "preferred")
    assert result.value.total == len(plan.documents)
    only_the_pin_was_asked()


def test_without_pymongo_a_read_of_the_serving_copy_names_the_extra(
    tmp_path: Path, placed: Placed, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setitem(sys.modules, "pymongo", None)
    opened = _opened(monkeypatch)
    # Under remote: the location has no usable target, and the error names the extra.
    with pytest.raises(ResolutionError, match=r"no usable target.*mongodb extra") as raised:
        _client(tmp_path / "remote", placed).documents.find(
            OBSERVATIONS, version=placed.version, policy="remote", provider=PROVIDER
        )
    assert "data-platform-access[mongodb]" in str(raised.value)
    assert raised.value.policy == "remote"
    assert isinstance(raised.value.__cause__, TargetError)
    _hidden(raised.value)
    assert opened == [PROVIDER] and placed.server.calls == []
    # Under preferred: a failed location, so the canonical Parquet is read instead.
    preferred = _client(tmp_path / "preferred", placed, healthy=True)
    result = preferred.documents.find(OBSERVATIONS, version=placed.version, policy="preferred")
    (record,) = result.records
    assert (record.provider_id, record.role, record.policy) == (P1, "canonical", "preferred")
    assert result.value.total == len(placed.placed.plans[OBSERVATIONS].documents)
    assert opened == [PROVIDER, PROVIDER, P1] and placed.server.calls == []


def test_documents_are_read_through_a_data_client(tmp_path: Path, placed: Placed) -> None:
    client = _client(tmp_path, placed)
    assert isinstance(client.documents, Documents) and client.documents.client is client
    with pytest.raises(TypeError):
        Documents(object())  # type: ignore[arg-type]
    page = DocumentPage((), None, 0)
    with pytest.raises(FrozenInstanceError):
        page.total = 1  # type: ignore[misc]
    assert isinstance(mongodb_reader(_setting(), MONGODB_SETTINGS, False), MongoRowReader)


def test_errors_of_the_serving_copy_are_access_errors_naming_its_label(
    tmp_path: Path, placed: Placed
) -> None:
    collection = placed.placed.plans[COUNTS].collection
    placed.server.documents(DATABASE, collection).clear()
    with pytest.raises(AccessError) as raised:
        _client(tmp_path, placed).documents.find(
            COUNTS, version=placed.version, policy="remote", provider=PROVIDER
        )
    assert isinstance(raised.value, VerificationFailed)
    assert raised.value.locations[-1] == f"location {PROVIDER} (serving, mongodb/documents)"
    _hidden(raised.value, collection)
