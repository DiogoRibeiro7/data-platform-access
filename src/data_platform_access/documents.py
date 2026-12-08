"""Document reads (A9): MongoDB serving copies verified as rows, and pages of documents.

A placement catalogue (:mod:`~data_platform_access.placements`) may list a table's ``serving``
copy in a document store: engine ``mongodb``, format ``documents``, with a receipt that verified
the table's canonical content hash. data-platform-connectors' ``document.publication.publish``
wrote that copy (one collection per Parquet pin, with the contract's ``$jsonSchema`` validator),
verified it in a separate session (``verify``: the validator, the count, the content hash of
every document read back) and only then recorded it in the provider's ledger,
``dpl_publications``, under ``<dataset>@<parquet sha256>``. This module is the read-only mirror
of that ``verify`` gate.

* :class:`MongoRowReader` is the :class:`~data_platform_access.serving.RowReader` of such a
  copy, registered here for engine ``mongodb`` and format ``documents``
  (:func:`~data_platform_access.targets.register_reader`, with the ``document-store``
  capability). Its target setting is ``DATA_PLATFORM_TARGET_<PROVIDER>=mongodb:reader``; the
  connection is connectors' MongoDB settings (``resolve_mongodb``) read from the client's
  environment, without settings files or legacy names, when the location is read and never
  before. Nothing about the connection comes from the catalogue, and no host, user, database,
  URI or query string reaches an error.
* :func:`read_documents` is its read, over connectors' ``MongoDocumentStore`` or any source of
  the same four read operations (:class:`DocumentSource`), and nothing else. A table that names
  no base catalogue (``ServingTable.catalog_sha256`` is ``None``) is refused before anything is
  read, as every serving reader refuses it. Then the ledger entry of exactly the table's pin
  (none is a :class:`~data_platform_access.errors.ResolutionError`, as for every serving
  reader; its ``content_sha256`` must be the table's, its ``catalog_sha256`` the base
  catalogue's when recorded, its document count the declared one, and its collection a name a
  publication writes; the collection is taken from it, never from the catalogue), then the
  collection's validator against the table's document contract, then the count against the
  limit and the declared row count, all before any document is read; then every document (one
  more than counted is asked for, and refused), each converted back to a row by the contract
  (core's ``DocumentContract.to_row``, as ``verify`` does), so that a correct copy hashes
  identically. :func:`~data_platform_access.serving.read_serving` then verifies the rows against
  the content hash. No write, no index or collection is created, and no query, filter,
  projection or limit is ever sent to the server.
* :meth:`Documents.find` (``client.documents.find``) returns a page of a pinned table's
  documents. Under ``preferred`` and ``remote`` it reads through the router like ``load``,
  which may reach the verified serving copy; under ``canonical``, ``local`` and ``offline`` it
  reads the canonical Parquet as ``load`` does. Either way the verified rows become documents
  through the same contract (``DocumentContract.to_document``), in key order, so the documents
  of a version are the same whichever location served them. The filter (equality on declared
  columns), the projection and the page are applied to the verified table afterwards, in this
  process, never by the server; there are no query operators.

The contract is rebuilt from the base entry's declared columns and key (its grain), as
connectors' ``DocumentPlan.build`` builds it from the ``SourceTable`` the lakehouse reads,
without reading the canonical Parquet: ``DocumentContract.from_source`` reads only the source's
dataset ID, columns and key, so a ``SourceTable`` with no rows gives the same contract.

PyMongo is reached only through connectors' store, which imports it on first use: the
``mongodb`` extra installs it, and a reader built without it is a
:class:`~data_platform_access.targets.TargetError` naming the extra, as for every serving
reader. Importing this module imports no driver.
"""

from __future__ import annotations

import base64
import binascii
import hashlib
import json
import re
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, field
from importlib.util import find_spec
from typing import Any, Protocol

from data_platform_connectors.document.mongodb.settings import (
    HOST,
    USERNAME,
    MongoSettings,
    resolve_mongodb,
)
from data_platform_connectors.document.mongodb.store import MongoDocumentStore
from data_platform_connectors.document.publication import LEDGER
from data_platform_core.config.errors import ConfigurationError
from data_platform_core.config.providers import Capability
from data_platform_core.documents.contracts import DocumentContract
from data_platform_core.tables import PublicationError, Row, SourceTable
from data_platform_lakehouse.archive.catalogue import TableEntry

from data_platform_access import outputs
from data_platform_access.cache import CachedEntry, EntryKind
from data_platform_access.client import (
    DataClient,
    _check_provider,
    _dataset,
    _Rows,
    _Session,
    _verified_bytes,
    _version,
)
from data_platform_access.errors import (
    PolicyRefused,
    ResolutionError,
    VerificationFailed,
    shown,
)
from data_platform_access.placements import Location
from data_platform_access.policy import Policy
from data_platform_access.result import RetrievalMetadata, Retrieved
from data_platform_access.serving import MAX_SERVING_ROWS, ServingTable
from data_platform_access.targets import (
    ReaderSpec,
    TargetError,
    TargetRefused,
    TargetSetting,
    register_reader,
)

ENGINE = "mongodb"
"""The engine of a MongoDB serving copy, in a placement catalogue's location."""
FORMAT = "documents"
"""The format of a document collection, in a placement catalogue's location."""
TARGET_KIND = "mongodb"
TARGET_ROLE = "reader"
"""A MongoDB provider's target setting is exactly ``mongodb:reader``."""
CAPABILITY = Capability.DOCUMENT_STORE
"""What the location's provider must offer (the router's provider-registry gate)."""
EXTRA = "mongodb"
"""The extra of data-platform-access that installs PyMongo."""
DRIVER = "pymongo"
DEFAULT_LIMIT = 100
MAX_LIMIT = 1000
"""The most documents in one page."""
MAX_TOKEN_LENGTH = 256
"""The longest page token accepted; the tokens :meth:`Documents.find` issues are far shorter."""

_COLLECTION = re.compile(r"[A-Za-z0-9_][A-Za-z0-9_-]{0,119}")
_SHA256 = re.compile(r"[0-9a-f]{64}")
_TOKEN = re.compile(r"[A-Za-z0-9_-]+")
_TOKEN_KEYS = frozenset({"offset", "query"})
_OPERATOR = ("$", ".")
"""Characters of MongoDB's query and path syntax, which no declared column holds."""

Document = dict[str, object]


class DocumentSource(Protocol):
    """The read operations of connectors' ``DocumentSink``: all a reader of documents calls.

    ``MongoDocumentStore`` is one. A source may declare ``schema_enforcement`` (``server``, the
    default, or ``client``), which names the validator gate as connectors' ``verify`` does.
    """

    def ledger_get(self, identifier: str) -> Mapping[str, object] | None: ...

    def validator(self, name: str) -> Mapping[str, object] | None: ...

    def count(self, name: str) -> int: ...

    def read_all(self, name: str, limit: int) -> list[Document]: ...


# The contract ---------------------------------------------------------------------------------


def document_contract(
    dataset_id: str,
    columns: Sequence[tuple[str, str]],
    keys: Sequence[str],
    *,
    catalog_sha256: str,
    parquet_sha256: str,
) -> DocumentContract:
    """The document contract of a table, as connectors' ``DocumentPlan.build`` makes it.

    From the declared columns and key alone: a ``SourceTable`` with no rows, named as the
    lakehouse's ``source_from_catalog`` names it, given to core's ``DocumentContract.
    from_source``. Raises core's ``PublicationError`` for a table that has no document form (a
    column type without a BSON mapping, a reserved field name, no key).
    """
    source = SourceTable(
        dataset_id=dataset_id,
        name=dataset_id.split(".", 1)[-1].replace("-", "_").lower(),
        columns=tuple(columns),
        keys=tuple(keys),
        catalog_sha256=catalog_sha256,
        parquet_sha256=parquet_sha256,
        rows=(),
    )
    return DocumentContract.from_source(source)


def entry_contract(entry: TableEntry) -> DocumentContract:
    """The document contract of a base catalogue entry: its columns and its grain."""
    return document_contract(
        entry.definition.dataset_id,
        entry.definition.columns,
        entry.definition.grain,
        catalog_sha256=entry.catalog_sha256,
        parquet_sha256=entry.parquet_sha256,
    )


# The reader of a serving copy -----------------------------------------------------------------


def _failed(label: str, reason: str, cause: BaseException | None = None) -> VerificationFailed:
    return VerificationFailed(
        f"The documents at {label} do not verify: {reason}. Nothing read from it is returned.",
        locations=(label,),
        cause=cause,
    )


def _limit(label: str, table: ServingTable, what: str, count: int, limit: int) -> PolicyRefused:
    return PolicyRefused(
        f"{what} {count} documents of {table.dataset_id} at {label}, over the {limit}-row limit "
        "of a serving read. No document was read.",
        locations=(label,),
    )


def _serving_contract(table: ServingTable, label: str) -> DocumentContract:
    if table.catalog_sha256 is None:
        reason = "the table names no base catalogue, so the ledger's catalogue cannot be checked"
        raise _failed(label, f"{reason}; nothing was read")
    if not table.keys:
        raise ResolutionError(
            f"The table {table.dataset_id} was given without its key, so its document contract "
            f"cannot be rebuilt; nothing was read from {label}.",
            locations=(label,),
        )
    try:
        return document_contract(
            table.dataset_id,
            table.columns,
            table.keys,
            catalog_sha256=table.catalog_sha256,
            parquet_sha256=table.parquet_sha256,
        )
    except PublicationError as error:
        raise ResolutionError(
            f"The table {table.dataset_id} has no document form ({type(error).__name__}), so "
            f"{label} cannot hold it; nothing was read.",
            locations=(label,),
            cause=error,
        ) from error


def _count(value: object) -> int | None:
    return value if type(value) is int and value >= 0 else None


def _accepted(
    entry: object, identifier: str, table: ServingTable, label: str, max_rows: int
) -> str:
    """Check the ledger entry of exactly the table's pin; return the collection it names.

    No entry is a :class:`~data_platform_access.errors.ResolutionError`: the copy cannot be
    located, as A8 and A10a report it. An entry that disagrees is
    :class:`~data_platform_access.errors.VerificationFailed`.
    """
    before = "; no document was read"
    if entry is None:
        raise ResolutionError(
            f"The documents at {label} cannot be located: its provider's ledger records no "
            f"accepted publication of {table.dataset_id} at Parquet SHA-256 "
            f"{table.parquet_sha256}; no other entry, collection or version is read{before}.",
            locations=(label,),
        )
    if not isinstance(entry, Mapping) or entry.get("_id") != identifier:
        raise _failed(label, f"the ledger entry read is not the one of the pin{before}")
    for name, expected in (
        ("dataset_id", table.dataset_id),
        ("parquet_sha256", table.parquet_sha256),
    ):
        if name in entry and entry[name] != expected:
            raise _failed(label, f"its ledger entry records another {name}{before}")
    if entry.get("content_sha256") != table.content_sha256:
        reason = (
            "its ledger records other content than the table's content_sha256 "
            f"{table.content_sha256}{before}"
        )
        raise _failed(label, reason)
    recorded = entry.get("catalog_sha256")
    if recorded is not None and recorded != table.catalog_sha256:
        reason = f"its ledger records another base catalogue than {table.catalog_sha256}{before}"
        raise _failed(label, reason)
    if "documents" in entry:
        documents = _count(entry["documents"])
        if documents is None:
            raise _failed(label, f"its ledger records no document count{before}")
        if documents > max_rows:
            raise _limit(label, table, "Its ledger records", documents, max_rows)
        if documents != table.rows:
            reason = (
                f"its ledger records {documents} document(s) where the table declares "
                f"{table.rows}{before}"
            )
            raise _failed(label, reason)
    collection = entry.get("collection")
    if (
        not isinstance(collection, str)
        or _COLLECTION.fullmatch(collection) is None
        or collection == LEDGER
    ):
        raise _failed(label, f"its ledger names no collection a publication writes{before}")
    return collection


def read_documents(
    source: DocumentSource,
    location: Location,
    table: ServingTable,
    *,
    max_rows: int = MAX_SERVING_ROWS,
) -> tuple[tuple[str, ...], list[Row]]:
    """Read a serving copy's documents as rows, read-only, as connectors' ``verify`` does.

    A table that names no base catalogue (``table.catalog_sha256`` is ``None``) is
    :class:`~data_platform_access.errors.VerificationFailed` before anything is read: the
    ledger's catalogue could not be checked. Then, in order, and nothing else:
    ``ledger_get("<dataset>@<parquet sha256>")`` (checked by the rules in the module docstring;
    the collection is the ledger's), ``validator(collection)`` against the table's document
    contract, ``count(collection)`` against ``max_rows`` and the declared row count, then
    ``read_all(collection, count + 1)``, which must return exactly
    ``count`` documents, each converted back to a row by the contract. No ledger entry for the
    pin is a :class:`~data_platform_access.errors.ResolutionError`, before anything else is
    asked. A difference is :class:`~data_platform_access.errors.VerificationFailed` (a ledger,
    validator or count difference before any document is read), a count over ``max_rows`` a
    :class:`~data_platform_access.errors.PolicyRefused`; each names ``location`` by its label
    only. Returns the declared column names and the rows, for
    :func:`~data_platform_access.serving.read_serving` to verify against the content hash.
    """
    label = location.label
    contract = _serving_contract(table, label)
    identifier = f"{table.dataset_id}@{table.parquet_sha256}"
    collection = _accepted(source.ledger_get(identifier), identifier, table, label, max_rows)
    server = getattr(source, "schema_enforcement", "server") == "server"
    gate = "validator" if server else "recorded contract"
    found = source.validator(collection)
    if (found is not None and not isinstance(found, Mapping)) or dict(
        found or {}
    ) != contract.json_schema():
        reason = f"the {gate} of its collection differs from the table's document contract"
        raise _failed(label, reason + "; no document was read")
    count = _count(source.count(collection))
    if count is None:
        raise _failed(label, "its collection's count is not a count; no document was read")
    if count > max_rows:
        raise _limit(label, table, "Its collection holds", count, max_rows)
    if count != table.rows:
        reason = (
            f"its collection holds {count} document(s) where the table declares {table.rows}; "
            "no document was read"
        )
        raise _failed(label, reason)
    documents = source.read_all(collection, count + 1)
    if not isinstance(documents, list) or len(documents) != count:
        size = len(documents) if isinstance(documents, list) else "no list of"
        raise _failed(label, f"{size} document(s) were read where {count} were counted")
    rows: list[Row] = []
    for number, document in enumerate(documents, 1):
        if not isinstance(document, Mapping):
            raise _failed(label, f"document {number} is not a document")
        try:
            rows.append(contract.to_row(document))
        except (PublicationError, TypeError, ValueError) as error:
            reason = (
                f"document {number} is not a document of the table's contract "
                f"({type(error).__name__})"
            )
            raise _failed(label, reason, error) from error
    return contract.names, rows


@dataclass(frozen=True, slots=True)
class MongoRowReader:
    """The :class:`~data_platform_access.serving.RowReader` of MongoDB serving copies.

    Built by :func:`mongodb_reader` from a provider's ``mongodb:reader`` target. Each read opens
    connectors' ``MongoDocumentStore`` over the resolved settings, runs
    :func:`read_documents` and closes it. ``least_privilege`` is ``None`` without a database
    user and ``False`` with one: connectors' MongoDB settings name one user, which publishes as
    well, so a read-only credential is never established.
    """

    provider_id: str
    settings: MongoSettings = field(repr=False)
    least_privilege: bool | None

    def read_rows(
        self, setting: TargetSetting, location: Location, table: ServingTable
    ) -> tuple[Sequence[str], Sequence[Sequence[object]]]:
        """Read every document of ``table``'s collection at ``location``, read-only, as rows."""
        with MongoDocumentStore(self.settings) as store:
            return read_documents(store, location, table)


def require_driver() -> None:
    """Refuse, naming the extra, a MongoDB read without PyMongo; nothing is imported here.

    A :class:`~data_platform_access.targets.TargetError`, as every serving reader reports a
    missing driver: the client reports it as a location with no usable target, which
    ``preferred`` moves on from.
    """
    if find_spec(DRIVER) is None:
        raise TargetError(
            "Reading a MongoDB serving copy needs PyMongo, which is not installed: install "
            f"data-platform-access with its {EXTRA} extra (data-platform-access[{EXTRA}]).",
        )


def mongodb_reader(
    setting: TargetSetting, environ: Mapping[str, str], require_least_privilege: bool
) -> MongoRowReader:
    """Build the reader of a provider's ``mongodb:reader`` target (the ``ReaderFactory``).

    Any other target is a :class:`~data_platform_access.targets.TargetError` naming the
    setting. Without PyMongo, a ``TargetError`` names the ``mongodb`` extra
    (:func:`require_driver`). Then connectors' ``resolve_mongodb`` reads the MongoDB settings
    from ``environ`` only (no settings file, no legacy name); unusable settings are a
    ``TargetError`` naming them, never their values. With ``require_least_privilege``, a
    database user (which connectors does not distinguish from the publisher's) is a
    :class:`~data_platform_access.targets.TargetRefused`. Nothing is requested here.
    """
    provider = setting.provider_id
    if setting.kind != TARGET_KIND or setting.argument != TARGET_ROLE:
        raise TargetError(
            f"Provider {provider}'s target is not one the MongoDB reader takes: it takes "
            f"{TARGET_KIND}:{TARGET_ROLE} only, with connectors' MongoDB settings in the "
            "environment.",
            settings=(setting.variable,),
        )
    require_driver()
    try:
        settings = resolve_mongodb(environ=environ, root=None, allow_legacy=False)
    except ConfigurationError as error:
        names = (*error.missing, *error.invalid)
        raise TargetError(
            f"The MongoDB settings of provider {provider}'s target are not usable "
            f"({', '.join(names) or 'they are incomplete'}).",
            settings=(setting.variable, *names),
        ) from error
    least_privilege = None if settings.username is None else False
    if require_least_privilege and least_privilege is not None:
        credential = USERNAME if settings.source.startswith(HOST) else settings.source
        raise TargetRefused(
            f"Provider {provider}'s target would be read with the database user of "
            f"{credential}, connectors' one MongoDB user, which is not a read-only credential, "
            "and least privilege is required.",
            settings=(credential,),
        )
    return MongoRowReader(provider, settings, least_privilege)


READER = ReaderSpec(ENGINE, FORMAT, CAPABILITY, mongodb_reader)
"""The reader of ``mongodb``/``documents`` locations, registered when this module is imported."""
register_reader(READER)


# Pages of documents ---------------------------------------------------------------------------


@dataclass(frozen=True, slots=True)
class DocumentPage:
    """One page of a table's documents, after the filter, in key order."""

    documents: tuple[Document, ...]
    """The page's documents: ``_id`` and the fields (the projected ones, with a projection)."""
    next_page_token: str | None
    """The token of the next page of the same query, or ``None`` on the last page."""
    total: int
    """How many documents match the filter, over every page."""


def _syntax(name: str) -> bool:
    return any(char in name for char in _OPERATOR)


def _conditions(filter: object) -> tuple[tuple[str, object], ...]:
    """The filter as ``(column, value)`` pairs sorted by column, checked before any read."""
    if filter is None:
        return ()
    if not isinstance(filter, Mapping):
        raise TypeError(
            "filter is a mapping of declared column names to values, each compared for equality."
        )
    pairs: list[tuple[str, object]] = []
    for name, value in filter.items():
        if not isinstance(name, str) or not name:
            raise TypeError("Every filter key is a nonempty column name.")
        if _syntax(name):
            raise ValueError(
                f"The filter key {shown(name)} looks like a query operator or path. A filter "
                "maps declared columns to values compared for equality after verification, in "
                "this process; it is never sent to a server and has no operators."
            )
        if isinstance(value, Mapping | list | tuple | set | frozenset):
            raise TypeError(
                f"The filter value of {name} is a plain value compared for equality, not a "
                "mapping or a collection: there are no query operators."
            )
        pairs.append((name, value))
    outputs.check_filters(tuple((name, "==", value) for name, value in pairs))
    return tuple(sorted(pairs, key=lambda pair: pair[0]))


def _projection(projection: object) -> tuple[str, ...]:
    if projection is None:
        return ()
    names = outputs.check_columns(projection)
    for name in names:
        if _syntax(name):
            raise ValueError(
                f"The projected field {shown(name)} looks like a query operator or path; a "
                "projection names declared columns."
            )
    return names


def _page_limit(limit: object) -> int:
    if type(limit) is not int or not 1 <= limit <= MAX_LIMIT:
        raise ValueError(f"limit is an integer from 1 to {MAX_LIMIT}.")
    return limit


def _query(
    dataset: str,
    version: str,
    conditions: tuple[tuple[str, object], ...],
    projection: tuple[str, ...],
) -> str:
    """The SHA-256 of the query a page token is bound to: dataset, version, filter, projection."""
    record = {
        "dataset": dataset,
        "version": version,
        "filter": [[name, type(value).__name__, repr(value)] for name, value in conditions],
        "projection": list(projection),
    }
    text = json.dumps(record, sort_keys=True, separators=(",", ":"), ensure_ascii=True)
    return hashlib.sha256(text.encode("ascii")).hexdigest()


def _token(offset: int, query: str) -> str:
    text = json.dumps({"offset": offset, "query": query}, sort_keys=True, separators=(",", ":"))
    return base64.urlsafe_b64encode(text.encode("ascii")).rstrip(b"=").decode("ascii")


def _offset(page_token: object, query: str) -> int:
    """The offset of ``page_token``, which must be a token of this same query."""
    if page_token is None:
        return 0
    refused = (
        "page_token is a token a previous page of this query returned (next_page_token); "
        "start again without one."
    )
    if (
        not isinstance(page_token, str)
        or len(page_token) > MAX_TOKEN_LENGTH
        or _TOKEN.fullmatch(page_token) is None
    ):
        raise ValueError(refused)
    try:
        raw = base64.urlsafe_b64decode(page_token + "=" * (-len(page_token) % 4))
        value = json.loads(raw.decode("ascii"))
    except (binascii.Error, UnicodeDecodeError, ValueError):
        raise ValueError(refused) from None
    if (
        not isinstance(value, dict)
        or set(value) != _TOKEN_KEYS
        or type(value["offset"]) is not int
        or value["offset"] < 1
        or not isinstance(value["query"], str)
        or _SHA256.fullmatch(value["query"]) is None
    ):
        raise ValueError(refused)
    if value["query"] != query:
        raise ValueError(
            "The page token belongs to another query (another dataset, version, filter or "
            "projection), and is refused; start again without one."
        )
    return int(value["offset"])


def _rows(table: Any, names: Sequence[str]) -> list[Row]:
    """The verified Arrow table's rows, in the declared column order, as Python values."""
    columns = [table.column(name).to_pylist() for name in names]
    return [tuple(values) for values in zip(*columns, strict=True)]


class Documents:
    """A pinned table's documents, verified, through one :class:`~data_platform_access.client.
    DataClient`: ``client.documents``.

    Every read follows the client's rules (one policy per call, the cache first, the router for
    a placement catalogue's table, nothing unverified, no other location or version after a
    failure but as ``preferred`` allows), and its result carries the read's metadata.
    """

    def __init__(self, client: DataClient) -> None:
        if not isinstance(client, DataClient):
            raise TypeError("Documents are read through a DataClient.")
        self._client = client

    @property
    def client(self) -> DataClient:
        return self._client

    def _read(
        self, session: _Session, entry: TableEntry, cached: CachedEntry
    ) -> Any:  # pyarrow.Table
        """The verified canonical Parquet, in the declared column order."""
        payload = _verified_bytes(
            session, EntryKind.PARQUET, cached.path, entry.parquet_sha256, entry.size_bytes
        )
        names = [name for name, _ in entry.definition.columns]
        try:
            return outputs.read_table(payload, names, ())
        except Exception as error:
            raise ResolutionError(
                f"The verified table {entry.parquet_sha256} could not be read as Parquet "
                f"({type(error).__name__}).",
                policy=session.policy,
                locations=(session.cache.location(EntryKind.PARQUET),),
                cause=error,
            ) from error

    def find(
        self,
        dataset: str,
        *,
        version: str,
        filter: Mapping[str, object] | None = None,
        projection: Sequence[str] | None = None,
        limit: int = DEFAULT_LIMIT,
        page_token: str | None = None,
        policy: Policy | str | None = None,
        provider: str | None = None,
    ) -> Retrieved[DocumentPage]:
        """One page of the documents of ``dataset`` at ``version``, verified.

        ``version`` and ``provider`` are as in :meth:`DataClient.load
        <data_platform_access.client.DataClient.load>`: a placement catalogue's identity is
        read through the router (``remote`` reads the location ``provider`` names, which may be
        a MongoDB serving copy), a v1 or v2 identity under ``offline``, ``canonical`` or
        ``local`` from the canonical Parquet. ``filter`` maps declared columns to values, each
        compared for equality (``None`` is refused, as in ``load``); ``projection`` names the
        declared columns each document keeps besides ``_id``; ``limit`` is from 1 to
        :data:`MAX_LIMIT`; ``page_token`` is the ``next_page_token`` of the previous page of
        the same query (dataset, version, filter and projection), and any other token is
        refused.

        Before anything is read: the arguments, and keys or fields that look like query
        operators or paths (``$``, ``.``) are refused. Before the table is read: the catalogue,
        the table's document contract (its declared columns and key) and every filtered or
        projected column. Then the whole table is read and verified, as ``load`` reads it, and
        converted to documents by the contract, in key order; the filter, the page and the
        projection are applied to them here, and never sent to a server. ``total`` counts the
        documents that match the filter.
        """
        client = self._client
        session = client._call(policy, version)
        _dataset(dataset, session.policy)
        _version(version, session.policy)
        _check_provider(provider, session.policy)
        conditions = _conditions(filter)
        fields = _projection(projection)
        size = _page_limit(limit)
        query = _query(dataset, version, conditions, fields)
        offset = _offset(page_token, query)
        session = client._recognise(session, version, provider)
        placement = client._placement(session, dataset, version) if session.routed else None
        entry = client._entry(session, dataset, version) if placement is None else placement.entry
        try:
            contract = entry_contract(entry)
        except PublicationError as error:
            raise ResolutionError(
                f"The table {dataset} at {version} has no document form "
                f"({type(error).__name__}); nothing was fetched.",
                policy=session.policy,
                locations=(client.cache.location(EntryKind.PARQUET),),
                cause=error,
            ) from error
        client._check_columns(session, entry, (*fields, *(name for name, _ in conditions)))
        metadata: RetrievalMetadata
        if placement is not None:
            read = client._read_placed(session, placement, (), provider, _Rows())
            metadata = read.metadata
            table = read.rows if read.cached is None else self._read(session, entry, read.cached)
        else:
            cached = session.resolve(EntryKind.PARQUET, entry.parquet_sha256, entry.size_bytes)
            metadata = client._metadata(session, entry, cached)
            table = self._read(session, entry, cached)
        expression = outputs.compile_filters(
            tuple((name, "==", value) for name, value in conditions), table.schema
        )
        if expression is not None:
            table = table.filter(expression)
        documents = self._documents(contract, _rows(table, contract.names), session, entry)
        total = len(documents)
        if offset and offset >= total:
            raise ValueError(
                "The page token's offset is past the last document of this query; start again "
                "without one."
            )
        page = documents[offset : offset + size]
        if fields:
            page = [{"_id": item["_id"], **{name: item[name] for name in fields}} for item in page]
        end = offset + len(page)
        token = _token(end, query) if end < total else None
        return Retrieved(DocumentPage(tuple(page), token, total), metadata)

    @staticmethod
    def _documents(
        contract: DocumentContract, rows: list[Row], session: _Session, entry: TableEntry
    ) -> list[Document]:
        """The verified rows as documents of the contract, in key order; each ``_id`` once."""
        names = contract.names
        positions = [names.index(key) for key in contract.keys]
        where = f"The table {entry.definition.dataset_id} at {entry.catalog_sha256}"
        locations = (session.cache.location(EntryKind.PARQUET),)
        try:
            documents = [contract.to_document(row) for row in rows]
            order = sorted(
                range(len(rows)), key=lambda index: tuple(rows[index][at] for at in positions)
            )
        except (PublicationError, TypeError) as error:
            raise ResolutionError(
                f"{where} holds verified rows that are not documents of its contract "
                f"({type(error).__name__}).",
                policy=session.policy,
                locations=locations,
                cause=error,
            ) from error
        if len({item["_id"] for item in documents}) != len(documents):
            raise ResolutionError(
                f"{where} holds two rows with one key, which no document collection holds.",
                policy=session.policy,
                locations=locations,
            )
        return [documents[index] for index in order]
