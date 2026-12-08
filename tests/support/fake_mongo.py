"""An in-memory MongoDB server behind a PyMongo-shaped driver that records every operation.

Shaped as data-platform-connectors' own tests fake PyMongo (``tests/test_document_mongodb_atlas
.py`` at ``v0.2.0``: a driver with ``MongoClient`` and ``ReplaceOne``, clients, databases,
collections and cursors), so that connectors' real ``MongoDocumentStore`` runs over it: for a
publication with connectors' ``publish``, and for access's reads. Like MongoDB with
``validationAction: error``, it enforces a collection's ``$jsonSchema`` validator on every
write; like PyMongo, it returns BSON dates as naive UTC datetimes.

Every operation is recorded in :attr:`Server.calls` as ``(operation, collection, detail)``,
where ``detail`` holds the operation's filter and limit, so two runs can be compared exactly.
:data:`READS` are the operations that read; anything else writes or changes the server.
:func:`use_driver` makes connectors' store load this driver instead of PyMongo. Nothing here
opens a socket.
"""

from __future__ import annotations

import json
from collections.abc import Iterator, Mapping
from dataclasses import dataclass, field
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import pytest
from data_platform_connectors.document.mongodb import store as store_module

READS = frozenset(
    {
        "connect",
        "list_collection_names",
        "list_collections",
        "find",
        "find_one",
        "count_documents",
        "limit",
        "sort",
        "close",
    }
)
"""The operations that only read (connecting and closing a client included)."""


class OperationFailure(Exception):
    """What PyMongo raises for a command the server refused; its text names the server."""

    def __init__(self, message: str, code: int) -> None:
        super().__init__(message)
        self.code = code


_TYPES: dict[str, Any] = {
    "string": lambda v: isinstance(v, str),
    "int": lambda v: isinstance(v, int) and not isinstance(v, bool) and -(2**31) <= v < 2**31,
    "long": lambda v: isinstance(v, int) and not isinstance(v, bool),
    "double": lambda v: isinstance(v, float),
    "bool": lambda v: isinstance(v, bool),
    "date": lambda v: isinstance(v, datetime),
    "null": lambda v: v is None,
}


def _valid(schema: Mapping[str, Any], document: Mapping[str, Any]) -> bool:
    if any(name not in document for name in schema.get("required", [])):
        return False
    properties = schema.get("properties", {})
    if schema.get("additionalProperties") is False and set(document) - set(properties):
        return False
    for name, spec in properties.items():
        if name in document:
            kinds = spec["bsonType"]
            kinds = [kinds] if isinstance(kinds, str) else kinds
            if not any(_TYPES[kind](document[name]) for kind in kinds):
                return False
    return True


def _stored(value: object) -> object:
    """A value as PyMongo returns it: a BSON date is a naive UTC datetime."""
    if isinstance(value, datetime) and value.tzinfo is not None:
        return value.astimezone(UTC).replace(tzinfo=None)
    return value


def _detail(**arguments: object) -> str:
    return json.dumps(arguments, sort_keys=True, default=repr)


@dataclass
class Server:
    """One MongoDB deployment: databases of collections of documents by ``_id``."""

    databases: dict[str, dict[str, dict[Any, dict[str, Any]]]] = field(default_factory=dict)
    validators: dict[tuple[str, str], dict[str, Any]] = field(default_factory=dict)
    calls: list[tuple[str, str, str]] = field(default_factory=list)
    uris: list[str] = field(default_factory=list)
    fail: Exception | None = None
    """Raised by every operation once set, as a server error would be."""

    def record(self, operation: str, name: str = "", **arguments: object) -> None:
        if self.fail is not None:
            raise self.fail
        self.calls.append((operation, name, _detail(**arguments)))

    def driver(self) -> SimpleNamespace:
        def client(uri: str, **options: Any) -> Client:
            self.uris.append(uri)
            self.record("connect")
            return Client(self)

        def replace_one(
            filter: dict[str, Any], document: dict[str, Any], upsert: bool
        ) -> tuple[Any, ...]:
            return ("replace", filter, document, upsert)

        return SimpleNamespace(MongoClient=client, ReplaceOne=replace_one)

    def documents(self, database: str, collection: str) -> dict[Any, dict[str, Any]]:
        """The stored documents of one collection, by ``_id``, to inspect or change in a test."""
        return self.databases[database][collection]

    def operations(self) -> set[str]:
        return {operation for operation, _, _ in self.calls}

    def writes(self) -> list[tuple[str, str, str]]:
        """Every recorded operation that is not a read."""
        return [call for call in self.calls if call[0] not in READS]


class Cursor:
    def __init__(self, server: Server, name: str, documents: list[dict[str, Any]]) -> None:
        self._server, self._name, self._documents = server, name, documents

    def limit(self, count: int) -> Cursor:
        self._server.record("limit", self._name, limit=count)
        return Cursor(self._server, self._name, self._documents[:count])

    def sort(self, key: str, direction: int) -> Cursor:
        self._server.record("sort", self._name, key=key)
        ordered = sorted(self._documents, key=lambda item: item[key], reverse=direction < 0)
        return Cursor(self._server, self._name, ordered)

    def __iter__(self) -> Iterator[dict[str, Any]]:
        return iter(self._documents)


class Collection:
    def __init__(self, server: Server, database: str, name: str) -> None:
        self.server, self.database, self.name = server, database, name

    @property
    def _docs(self) -> dict[Any, dict[str, Any]]:
        """Documents for writing; creates the collection as MongoDB does on a first write."""
        return self.server.databases.setdefault(self.database, {}).setdefault(self.name, {})

    @property
    def _existing(self) -> dict[Any, dict[str, Any]]:
        return self.server.databases.get(self.database, {}).get(self.name, {})

    def _check(self, document: dict[str, Any]) -> None:
        schema = self.server.validators.get((self.database, self.name))
        if schema is not None and not _valid(schema, document):
            raise OperationFailure("Document failed validation at db.example.invalid", 121)

    def bulk_write(self, requests: list[tuple[Any, ...]], ordered: bool) -> SimpleNamespace:
        self.server.record("bulk_write", self.name, requests=len(requests))
        for _, filter, document, _ in requests:
            self._check(document)
            self._docs[filter["_id"]] = dict(document)
        return SimpleNamespace(acknowledged=True)

    def insert_one(self, document: dict[str, Any], session: Any = None) -> SimpleNamespace:
        self.server.record("insert_one", self.name)
        if document["_id"] in self._docs:
            raise OperationFailure("E11000 duplicate key", 11000)
        self._check(document)
        self._docs[document["_id"]] = dict(document)
        return SimpleNamespace(inserted_id=document["_id"])

    def find(self, filter: dict[str, Any] | None = None, projection: Any = None) -> Cursor:
        self.server.record("find", self.name, filter=filter, projection=projection)
        documents = [
            {key: _stored(value) for key, value in item.items()} for item in self._existing.values()
        ]
        return Cursor(self.server, self.name, documents)

    def find_one(self, filter: dict[str, Any], projection: Any = None) -> dict[str, Any] | None:
        self.server.record("find_one", self.name, filter=filter, projection=projection)
        found = self._existing.get(filter["_id"])
        return None if found is None else {key: _stored(value) for key, value in found.items()}

    def count_documents(self, filter: dict[str, Any]) -> int:
        self.server.record("count_documents", self.name, filter=filter)
        return len(self._existing)


class Database:
    def __init__(self, server: Server, name: str) -> None:
        self.server, self.name = server, name

    def _collections(self) -> dict[str, dict[Any, dict[str, Any]]]:
        return self.server.databases.setdefault(self.name, {})

    def list_collection_names(self, filter: Any = None) -> list[str]:
        self.server.record("list_collection_names", filter=filter)
        return list(self._collections())

    def list_collections(self, filter: dict[str, Any]) -> list[dict[str, Any]]:
        name = filter["name"]
        self.server.record("list_collections", name, filter=filter)
        if name not in self._collections():
            return []
        schema = self.server.validators.get((self.name, name))
        options = {} if schema is None else {"validator": {"$jsonSchema": schema}}
        return [{"name": name, "type": "collection", "options": options}]

    def create_collection(self, name: str, validator: Any = None, **options: Any) -> None:
        self.server.record("create_collection", name)
        if name in self._collections():
            raise OperationFailure("Collection already exists", 48)
        self._collections()[name] = {}
        if validator is not None:
            assert options.get("validationAction", "error") == "error"
            self.server.validators[(self.name, name)] = validator["$jsonSchema"]

    def drop_collection(self, name: str) -> None:
        self.server.record("drop_collection", name)
        self._collections().pop(name, None)

    def command(self, name: str, *args: Any) -> dict[str, Any]:
        self.server.record("command", name)
        return {}

    def __getitem__(self, name: str) -> Collection:
        return Collection(self.server, self.name, name)


class Client:
    def __init__(self, server: Server) -> None:
        self.server = server

    def __getitem__(self, name: str) -> Database:
        return Database(self.server, name)

    def close(self) -> None:
        self.server.record("close")


def use_driver(monkeypatch: pytest.MonkeyPatch, server: Server) -> None:
    """Make connectors' ``MongoDocumentStore`` load ``server``'s driver instead of PyMongo."""
    monkeypatch.setattr(store_module, "load_driver", server.driver)
