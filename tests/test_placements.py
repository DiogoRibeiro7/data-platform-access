"""Placement catalogues: the encoder, and each refusal of the parser and of the binding.

A7b: a table's ``content_sha256`` in the canonical form and the identity, and the rules of
content receipts, each refusal tested in code, in the encoder and in the parser."""

from __future__ import annotations

import copy
import hashlib
import json
from collections.abc import Callable
from typing import Any

import pytest
from data_platform_lakehouse.archive.catalogue import TableEntry, canonical, parse_manifest
from support.curated_archive import COUNTS, DATASETS, OBSERVATIONS, Published, build_archive
from support.placed_archive import (
    NAMESPACE,
    P1,
    P2,
    P3,
    ROWS_ENGINE,
    ROWS_FORMAT,
    location,
    placed,
    reference,
    rows_location,
    table_content,
)

from data_platform_access import placements
from data_platform_access.placements import (
    MAX_LOCATIONS,
    MAX_MANIFEST_BYTES,
    BaseCatalogue,
    Location,
    PlacementError,
    Receipt,
    TablePlacement,
    bind,
    encode,
    identity_of,
    logical_name,
    parse,
    read_manifest,
)

Value = dict[str, Any]


class Base:
    def __init__(self, published: Published, entries: tuple[TableEntry, ...]) -> None:
        self.published = published
        self.entries = entries
        self.ref = BaseCatalogue(NAMESPACE, published.catalog_sha256)


@pytest.fixture(scope="module")
def base(tmp_path_factory: pytest.TempPathFactory) -> Base:
    root = tmp_path_factory.mktemp("placements")
    published = build_archive(root / "work", root / "archive")
    raw = (root / "archive" / f"catalog/v2/{published.catalog_sha256}.json").read_bytes()
    return Base(published, tuple(parse_manifest(raw, published.catalog_sha256)))


@pytest.fixture(scope="module")
def other(tmp_path_factory: pytest.TempPathFactory) -> Base:
    root = tmp_path_factory.mktemp("other")
    published = build_archive(root / "work", root / "archive", variant=1)
    raw = (root / "archive" / f"catalog/v2/{published.catalog_sha256}.json").read_bytes()
    return Base(published, tuple(parse_manifest(raw, published.catalog_sha256)))


def _payload(base: Base) -> bytes:
    return encode(base.ref, placed(base.published, (P1, "canonical"), (P2, "serving")))


def _value(base: Base) -> Value:
    value = json.loads(_payload(base))
    assert isinstance(value, dict)
    return value


def _reencoded(value: Value) -> tuple[bytes, str]:
    payload = canonical(value)
    return payload, identity_of(payload)


# The encoder ----------------------------------------------------------------------------------


def test_the_encoder_is_pure_and_deterministic(base: Base) -> None:
    published = base.published
    forward = placed(published, (P1, "canonical"), (P2, "serving"), (P3, "serving"))
    backward = [
        TablePlacement(table.dataset_id, table.parquet_sha256, tuple(reversed(table.locations)))
        for table in reversed(forward)
    ]
    first = encode(base.ref, forward)
    assert encode(base.ref, backward) == first == encode(base.ref, iter(forward))
    assert identity_of(first) == hashlib.sha256(first).hexdigest()
    # The lakehouse's canonical JSON: sorted keys, compact, one trailing newline.
    assert canonical(json.loads(first)) == first and first.endswith(b"}\n")
    value = json.loads(first)
    assert value["schema_version"] == 4
    assert value["base"] == {"namespace": NAMESPACE, "catalog_sha256": published.catalog_sha256}
    assert [table["dataset_id"] for table in value["tables"]] == sorted(DATASETS)
    assert [item["provider_id"] for item in value["tables"][0]["locations"]] == [P1, P2, P3]
    # A table that records no content hash still has the key, null.
    assert all(table["content_sha256"] is None for table in value["tables"])
    assert sorted(value["tables"][0]) == [
        "content_sha256",
        "dataset_id",
        "locations",
        "parquet_sha256",
    ]


def test_the_encoded_catalogue_reads_back_and_binds_to_its_base(base: Base) -> None:
    payload = _payload(base)
    identity = identity_of(payload)
    seen: list[BaseCatalogue] = []

    def resolve(ref: BaseCatalogue) -> tuple[TableEntry, ...]:
        seen.append(ref)
        return base.entries

    catalogue = parse(payload, identity, resolve)
    assert seen == [base.ref] and catalogue.identity == identity
    for dataset in DATASETS:
        placement = catalogue.placement(dataset)
        assert placement is not None and placement.catalog_sha256 == identity
        assert placement.entry.parquet_sha256 == base.published.parquet(dataset)
        assert placement.canonical.provider_id == P1
        assert [item.provider_id for item in placement.locations] == [P1, P2]
        assert placement.named(P2) is not None and placement.named(P3) is None
    assert catalogue.placement("example.missing") is None
    assert placements.key(identity) == f"catalog/v4/{identity}.json"


def test_a_new_location_makes_a_new_identity_and_leaves_the_table_hashes(base: Base) -> None:
    old = encode(base.ref, placed(base.published, (P1, "canonical")))
    new = encode(base.ref, placed(base.published, (P1, "canonical"), (P2, "serving")))
    assert identity_of(old) != identity_of(new)
    for payload in (old, new):
        tables = json.loads(payload)["tables"]
        assert {t["dataset_id"]: t["parquet_sha256"] for t in tables} == {
            dataset: base.published.parquet(dataset) for dataset in DATASETS
        }


@pytest.mark.parametrize(
    "tables",
    [[], "duplicate", "other"],
    ids=["no table", "a table twice", "not a TablePlacement"],
)
def test_the_encoder_refuses_what_it_cannot_encode(base: Base, tables: object) -> None:
    items: Any = tables
    if tables == "duplicate":
        items = placed(base.published, (P1, "canonical")) * 2
    elif tables == "other":
        items = [{"dataset_id": COUNTS}]
    with pytest.raises(PlacementError):
        encode(base.ref, items)
    with pytest.raises(PlacementError):
        encode("catalog/v2", placed(base.published, (P1, "canonical")))  # type: ignore[arg-type]


# Read refusals --------------------------------------------------------------------------------


def test_the_identity_must_be_a_full_sha256(base: Base) -> None:
    payload = _payload(base)
    identity = identity_of(payload)
    for bad in (identity[:12], identity.upper(), "latest", "", None):
        with pytest.raises(PlacementError, match="full lowercase SHA-256"):
            read_manifest(payload, bad)  # type: ignore[arg-type]


def test_the_bytes_must_hash_to_the_identity(base: Base, other: Base) -> None:
    payload = _payload(base)
    with pytest.raises(PlacementError, match="do not hash to its identity"):
        read_manifest(payload, identity_of(_payload(other)))
    with pytest.raises(PlacementError, match="do not hash"):
        read_manifest(payload[:-1] + b" ", identity_of(payload))


def test_the_bytes_must_be_bytes_within_the_manifest_limit(base: Base) -> None:
    payload = _payload(base)
    with pytest.raises(PlacementError, match="read from bytes"):
        read_manifest(payload.decode(), identity_of(payload))  # type: ignore[arg-type]
    big = b" " * (MAX_MANIFEST_BYTES + 1)
    with pytest.raises(PlacementError, match="manifest limit"):
        read_manifest(big, identity_of(big))


def test_the_bytes_must_be_canonical_json(base: Base) -> None:
    value = _value(base)
    for payload in (
        b"not json",
        json.dumps(value, indent=1).encode(),
        json.dumps(value, sort_keys=True).encode(),
        canonical(value)[:-1],
    ):
        with pytest.raises(PlacementError, match=r"not JSON|canonical JSON form"):
            read_manifest(payload, identity_of(payload))
    payload = b'{"base":{},"schema_version":4,"tables":[],"x":NaN}\n'
    with pytest.raises(PlacementError):
        read_manifest(payload, identity_of(payload))


def _set(path: tuple[object, ...], new: object) -> Callable[[Value], None]:
    def change(value: Value) -> None:
        target: Any = value
        for part in path[:-1]:
            target = target[part]
        target[path[-1]] = new

    return change


def _delete(path: tuple[object, ...]) -> Callable[[Value], None]:
    def change(value: Value) -> None:
        target: Any = value
        for part in path[:-1]:
            target = target[part]
        del target[path[-1]]

    return change


LOCATION = ("tables", 0, "locations", 0)
SERVING = ("tables", 0, "locations", 1)
SHAPED = [
    "https://example.invalid/bucket",
    "example.invalid",
    "s3://example-bucket",
    "example-bucket.example.invalid",
    "example_bucket",
    "user@example.invalid",
    "example/a",
    "Example-A",
    "example a",
    "",
    "-example",
    "example-",
    "example--a",
    "acct-123456",
    "project-1234567890",
    "key-0123456789ab",
    "a1b2c3d4e5f6a7b8",
    "x" * 25,
    "-".join(["abc"] * 17),
]
"""Values shaped like URLs, hosts, buckets, e-mail addresses, paths, account or project numbers,
key identifiers, or not lowercase logical names: each is refused as a provider, engine or
format."""
REFUSED: list[tuple[str, Callable[[Value], None], str]] = [
    ("an unknown top-level key", _set(("endpoint",), "example"), "exactly the keys"),
    ("a missing top-level key", _delete(("tables",)), "exactly the keys"),
    ("schema version 3", _set(("schema_version",), 3), "schema_version 4"),
    ("schema version as text", _set(("schema_version",), "4"), "schema_version 4"),
    ("schema version as a bool", _set(("schema_version",), True), "schema_version 4"),
    ("a v3 base", _set(("base", "namespace"), "catalog/v3"), "catalog/v1 or catalog/v2"),
    ("a v4 base", _set(("base", "namespace"), "catalog/v4"), "catalog/v1 or catalog/v2"),
    ("a short base identity", _set(("base", "catalog_sha256"), "ab" * 6), "full lowercase"),
    ("a base named latest", _set(("base", "catalog_sha256"), "latest"), "full lowercase"),
    ("an unknown base key", _set(("base", "bucket"), "example"), "exactly the keys"),
    ("no table", _set(("tables",), []), "one table or more"),
    ("tables as an object", _set(("tables",), {}), "one table or more"),
    ("an unknown table key", _set(("tables", 0, "account"), "example"), "exactly the keys"),
    ("a missing table key", _delete(("tables", 0, "parquet_sha256")), "exactly the keys"),
    ("no content_sha256 key", _delete(("tables", 0, "content_sha256")), "exactly the keys"),
    ("a short content hash", _set(("tables", 0, "content_sha256"), "ab"), "full lowercase"),
    ("a content hash named latest", _set(("tables", 0, "content_sha256"), "latest"), "full"),
    ("a content hash as a number", _set(("tables", 0, "content_sha256"), 1), "full lowercase"),
    ("an uppercase content hash", _set(("tables", 0, "content_sha256"), "C" * 64), "full"),
    ("a bad dataset ID", _set(("tables", 0, "dataset_id"), "Example.Counts"), "dataset_id"),
    ("a short table hash", _set(("tables", 0, "parquet_sha256"), "ab"), "full lowercase"),
    ("no location", _set(("tables", 0, "locations"), []), "between 1 and"),
    ("an unknown location key", _set((*LOCATION, "endpoint"), "example"), "exactly the keys"),
    ("a host key", _set((*LOCATION, "host"), "example"), "exactly the keys"),
    ("a credential key", _set((*LOCATION, "secret"), "example"), "exactly the keys"),
    ("a missing location key", _delete((*LOCATION, "engine")), "exactly the keys"),
    ("a missing receipt", _delete((*LOCATION, "receipt")), "exactly the keys"),
    ("a role that is not one", _set((*LOCATION, "role"), "primary"), "canonical, serving"),
    ("a receipt that is text", _set((*LOCATION, "receipt"), "example"), "is an object"),
    (
        "a receipt with a URL",
        _set((*LOCATION, "receipt", "url"), "https://example.invalid"),
        "any other key",
    ),
    ("a receipt with no reference", _delete((*LOCATION, "receipt", "reference")), "reference"),
    ("a receipt with no hash", _delete((*LOCATION, "receipt", "parquet_sha256")), "one of"),
    (
        "a receipt with two hashes",
        _set((*LOCATION, "receipt", "content_sha256"), "0" * 64),
        "one of",
    ),
    ("a short receipt hash", _set((*LOCATION, "receipt", "parquet_sha256"), "ab"), "full"),
    ("a short reference", _set((*LOCATION, "receipt", "reference"), "ab"), "full lowercase"),
    ("a receipt for other bytes", _set((*SERVING, "receipt", "parquet_sha256"), "0" * 64), "other"),
    ("two canonical locations", _set((*SERVING, "role"), "canonical"), "exactly one canonical"),
    ("no canonical location", _set((*LOCATION, "role"), "serving"), "exactly one canonical"),
    ("a provider twice", _set((*SERVING, "provider_id"), P1), "more than once"),
    ("a canonical copy that is not Parquet", _set((*LOCATION, "format"), "csv"), "format parquet"),
]


Case = tuple[str, Callable[[Value], None], str, str | None]


def _refusal_cases() -> list[Case]:
    cases: list[Case] = [(name, change, message, None) for name, change, message in REFUSED]
    for field in ("provider_id", "engine", "format"):
        for shaped in SHAPED:
            change = _set((*LOCATION, field), shaped)
            cases.append((f"{field} {shaped!r}", change, "logical name|identifier", shaped))
    return cases


@pytest.mark.parametrize(
    ("change", "message", "refused"),
    [case[1:] for case in _refusal_cases()],
    ids=[case[0] for case in _refusal_cases()],
)
def test_each_refusal(
    base: Base, change: Callable[[Value], None], message: str, refused: str | None
) -> None:
    value = copy.deepcopy(_value(base))
    change(value)
    payload, identity = _reencoded(value)
    with pytest.raises(PlacementError) as raised:
        read_manifest(payload, identity)
    text = str(raised.value)
    assert any(part in text for part in message.split("|")), text
    # A refusal names the field and where it is, never the value refused.
    assert "example.invalid" not in text and "https" not in text
    if refused:
        assert refused not in text


def test_more_locations_than_the_limit_are_refused(base: Base) -> None:
    value = _value(base)
    table = value["tables"][0]
    sha256 = table["parquet_sha256"]
    table["locations"] = [location(P1, sha256).describe()] + [
        location(f"example-{index}", sha256, role="serving").describe()
        for index in range(MAX_LOCATIONS)
    ]
    table["locations"][1:] = sorted(table["locations"][1:], key=lambda item: item["provider_id"])
    payload, identity = _reencoded(value)
    with pytest.raises(PlacementError, match=f"between 1 and {MAX_LOCATIONS}"):
        read_manifest(payload, identity)


def test_locations_and_tables_must_be_in_canonical_order(base: Base) -> None:
    value = _value(base)
    value["tables"][0]["locations"].reverse()
    payload, identity = _reencoded(value)
    with pytest.raises(PlacementError, match="canonical order"):
        read_manifest(payload, identity)
    value = _value(base)
    value["tables"].reverse()
    payload, identity = _reencoded(value)
    with pytest.raises(PlacementError, match="in dataset order"):
        read_manifest(payload, identity)
    value = _value(base)
    value["tables"][1] = copy.deepcopy(value["tables"][0])
    payload, identity = _reencoded(value)
    with pytest.raises(PlacementError, match="once each"):
        read_manifest(payload, identity)


# Locations and receipts in code ---------------------------------------------------------------


def test_a_location_holds_only_logical_names_and_a_receipt() -> None:
    sha256 = "a" * 64
    receipt = Receipt("parquet_sha256", sha256, reference(P1, sha256))
    good = Location(P1, "s3", "parquet", "canonical", receipt)
    assert good.label == f"location {P1} (canonical, s3/parquet)"
    assert good.describe() == {
        "provider_id": P1,
        "engine": "s3",
        "format": "parquet",
        "role": "canonical",
        "receipt": {"parquet_sha256": sha256, "reference": reference(P1, sha256)},
    }
    for shaped in SHAPED:
        with pytest.raises(PlacementError, match=r"logical name|identifier") as raised:
            Location(shaped, "s3", "parquet", "canonical", receipt)
        assert not shaped or shaped not in str(raised.value)
    with pytest.raises(PlacementError, match="role"):
        Location(P1, "s3", "parquet", "primary", receipt)  # type: ignore[arg-type]
    with pytest.raises(PlacementError, match="Receipt"):
        Location(P1, "s3", "parquet", "canonical", {"parquet_sha256": sha256})  # type: ignore[arg-type]
    with pytest.raises(PlacementError, match="format parquet only"):
        Location(P1, "duckdb", "duckdb", "serving", receipt)
    content = Receipt("content_sha256", sha256, reference(P1, sha256))
    rows = Location(P2, ROWS_ENGINE, ROWS_FORMAT, "serving", content)
    assert rows.describe()["receipt"] == {
        "content_sha256": sha256,
        "reference": reference(P1, sha256),
    }
    assert rows.label == f"location {P2} (serving, {ROWS_ENGINE}/{ROWS_FORMAT})"
    with pytest.raises(PlacementError, match="canonical location holds the Parquet"):
        Location(P1, "s3", "parquet", "canonical", content)
    with pytest.raises(PlacementError, match="canonical location holds the Parquet"):
        Location(P1, ROWS_ENGINE, ROWS_FORMAT, "canonical", content)
    with pytest.raises(PlacementError, match="format parquet is a copy of the Parquet artifact"):
        Location(P2, "s3", "parquet", "serving", content)
    with pytest.raises(PlacementError):
        Receipt("md5", sha256, sha256)  # type: ignore[arg-type]
    with pytest.raises(PlacementError):
        Receipt("parquet_sha256", sha256, "reference")


def test_logical_names() -> None:
    for name in ("example-a", "s3", "parquet", "a", "example-provider-2", "abc-" * 15 + "abc"):
        assert logical_name(name, "A name") == name
    for value in [*SHAPED, None, 1, "a" * 64]:
        with pytest.raises(PlacementError):
            logical_name(value, "A name")


# Binding refusals -----------------------------------------------------------------------------


def _manifest(base: Base, tables: list[TablePlacement]) -> placements.PlacementManifest:
    payload = encode(base.ref, tables)
    return read_manifest(payload, identity_of(payload))


def test_binding_refuses_a_table_hash_that_disagrees_with_the_base(base: Base, other: Base) -> None:
    # The other version's tables, placed over this base: never substituted.
    manifest = _manifest(other, placed(other.published, (P1, "canonical")))
    moved = placements.PlacementManifest(manifest.identity, base.ref, manifest.tables)
    with pytest.raises(PlacementError, match="other Parquet bytes than its base"):
        bind(moved, base.entries)


def test_binding_refuses_entries_of_another_base(base: Base, other: Base) -> None:
    manifest = _manifest(base, placed(base.published, (P1, "canonical")))
    with pytest.raises(PlacementError, match="base catalogue's own"):
        bind(manifest, other.entries)
    with pytest.raises(PlacementError, match="base catalogue's own"):
        parse(_payload(base), identity_of(_payload(base)), lambda _: other.entries)


def test_binding_refuses_tables_the_base_does_not_hold_and_tables_it_leaves_out(
    base: Base,
) -> None:
    manifest = _manifest(base, placed(base.published, (P1, "canonical")))
    only_counts = tuple(e for e in base.entries if e.definition.dataset_id == COUNTS)
    with pytest.raises(PlacementError, match="does not hold"):
        bind(manifest, only_counts)
    partial = _manifest(base, placed(base.published, (P1, "canonical"))[:1])
    with pytest.raises(PlacementError, match=f"does not place {OBSERVATIONS}"):
        bind(partial, base.entries)


def test_binding_refuses_a_base_in_the_wrong_namespace(base: Base) -> None:
    payload = encode(
        BaseCatalogue("catalog/v1", base.published.catalog_sha256),
        placed(base.published, (P1, "canonical")),
    )
    with pytest.raises(PlacementError, match="wrong version namespace"):
        parse(payload, identity_of(payload), lambda _: base.entries)


def test_binding_keeps_the_content_hash_the_placement_catalogue_records(base: Base) -> None:
    published = base.published
    tables = [
        TablePlacement(
            dataset,
            published.parquet(dataset),
            (
                location(P1, published.parquet(dataset)),
                location(P2, published.parquet(dataset), role="serving"),
                rows_location(P3, table_content(published, dataset)),
            ),
            table_content(published, dataset),
        )
        for dataset in DATASETS
    ]
    payload = encode(base.ref, tables)
    catalogue = parse(payload, identity_of(payload), lambda _: base.entries)
    for dataset in DATASETS:
        placement = catalogue.placement(dataset)
        assert placement is not None
        assert placement.content_sha256 == table_content(published, dataset)
        assert [item.provider_id for item in placement.locations] == [P1, P2, P3]
        rows = placement.named(P3)
        assert rows is not None and rows.receipt.verified == "content_sha256"
        assert rows.receipt.sha256 == placement.content_sha256
    # A table that records none binds too, with None: the hash is optional.
    plain = encode(base.ref, placed(published, (P1, "canonical")))
    catalogue = parse(plain, identity_of(plain), lambda _: base.entries)
    assert all(item.content_sha256 is None for item in catalogue.placements)


def test_the_content_hash_is_in_the_canonical_form_and_the_identity(base: Base) -> None:
    published = base.published
    without = encode(base.ref, placed(published, (P1, "canonical")))
    with_hash = encode(base.ref, placed(published, (P1, "canonical"), content=True))
    assert identity_of(without) != identity_of(with_hash)
    for payload in (without, with_hash):
        assert canonical(json.loads(payload)) == payload
    tables = json.loads(with_hash)["tables"]
    assert {table["dataset_id"]: table["content_sha256"] for table in tables} == {
        dataset: table_content(published, dataset) for dataset in DATASETS
    }
    # The table hashes are the base's in both.
    for payload in (without, with_hash):
        assert {t["dataset_id"]: t["parquet_sha256"] for t in json.loads(payload)["tables"]} == {
            dataset: published.parquet(dataset) for dataset in DATASETS
        }
    # Another content hash is another identity.
    other = [
        TablePlacement(t.dataset_id, t.parquet_sha256, t.locations, "f" * 64)
        for t in placed(published, (P1, "canonical"))
    ]
    assert identity_of(encode(base.ref, other)) not in {
        identity_of(without),
        identity_of(with_hash),
    }


CONTENT = "c" * 64
"""An example table content hash."""
OTHER_CONTENT = "d" * 64


def _rows_value(base: Base) -> Value:
    """A catalogue whose first table records ``CONTENT`` and lists a serving copy as rows."""
    tables = placed(base.published, (P1, "canonical"))
    first = tables[0]
    tables[0] = TablePlacement(
        first.dataset_id,
        first.parquet_sha256,
        (*first.locations, rows_location(P2, CONTENT)),
        CONTENT,
    )
    value = json.loads(encode(base.ref, tables))
    assert isinstance(value, dict)
    return value


ROWS = ("tables", 0, "locations", 1)
CONTENT_REFUSED: list[tuple[str, Callable[[Value], None], str]] = [
    (
        "a content receipt for other content",
        _set((*ROWS, "receipt", "content_sha256"), OTHER_CONTENT),
        "other content than the table's content_sha256",
    ),
    (
        "a table content hash its receipt does not match",
        _set(("tables", 0, "content_sha256"), OTHER_CONTENT),
        "other content than the table's content_sha256",
    ),
    (
        "a content receipt and no table content hash",
        _set(("tables", 0, "content_sha256"), None),
        "records no content_sha256",
    ),
    (
        "a content receipt on a Parquet-format copy",
        _set((*ROWS, "format"), "parquet"),
        "format parquet is a copy of the Parquet artifact",
    ),
    (
        "a Parquet receipt on a copy in another format",
        _set((*ROWS, "receipt"), {"parquet_sha256": "0" * 64, "reference": "1" * 64}),
        "format parquet only",
    ),
]


@pytest.mark.parametrize(
    ("change", "message"),
    [case[1:] for case in CONTENT_REFUSED],
    ids=[case[0] for case in CONTENT_REFUSED],
)
def test_each_content_receipt_refusal_when_read(
    base: Base, change: Callable[[Value], None], message: str
) -> None:
    value = _rows_value(base)
    payload, identity = _reencoded(value)
    assert read_manifest(payload, identity).tables[0].content_sha256 == CONTENT
    change(value)
    payload, identity = _reencoded(value)
    with pytest.raises(PlacementError, match=message) as raised:
        read_manifest(payload, identity)
    assert OTHER_CONTENT not in str(raised.value) and CONTENT not in str(raised.value)
    # ... and so is the whole parse, before any base is resolved.
    with pytest.raises(PlacementError, match=message):
        parse(payload, identity, lambda _: pytest.fail("the base was resolved"))


def test_a_content_receipt_on_the_canonical_location_is_refused_when_read(base: Base) -> None:
    value = _rows_value(base)
    value["tables"][0]["locations"][0]["receipt"] = {
        "content_sha256": CONTENT,
        "reference": "1" * 64,
    }
    payload, identity = _reencoded(value)
    with pytest.raises(PlacementError, match="canonical location holds the Parquet"):
        read_manifest(payload, identity)


def test_content_receipts_are_refused_in_code_and_by_the_encoder(base: Base) -> None:
    published = base.published
    sha256 = published.parquet(COUNTS)
    canonical_copy = location(P1, sha256)
    for content, rows, message in (
        (None, rows_location(P2, CONTENT), "records no content_sha256"),
        (OTHER_CONTENT, rows_location(P2, CONTENT), "other content"),
        (CONTENT, rows_location(P2, OTHER_CONTENT), "other content"),
    ):
        with pytest.raises(PlacementError, match=message):
            TablePlacement(COUNTS, sha256, (canonical_copy, rows), content)
    with pytest.raises(PlacementError, match="full lowercase SHA-256"):
        TablePlacement(COUNTS, sha256, (canonical_copy,), "latest")
    good = TablePlacement(COUNTS, sha256, (canonical_copy, rows_location(P2, CONTENT)), CONTENT)
    assert good.describe()["content_sha256"] == CONTENT
    # The encoder writes only what the parser reads back: the table is checked when it is made.
    payload = encode(base.ref, [good, *placed(published, (P1, "canonical"))[1:]])
    assert read_manifest(payload, identity_of(payload)).tables[0] == good


def test_binding_refuses_what_is_not_a_manifest(base: Base) -> None:
    with pytest.raises(PlacementError):
        bind(_payload(base), base.entries)  # type: ignore[arg-type]


def test_a_base_catalogue_is_v1_or_v2_by_full_identity() -> None:
    assert BaseCatalogue("catalog/v1", "a" * 64).schema_version == 1
    assert BaseCatalogue("catalog/v2", "a" * 64).schema_version == 2
    for namespace, identity in (("catalog/v3", "a" * 64), ("catalog/v2", "latest")):
        with pytest.raises(PlacementError):
            BaseCatalogue(namespace, identity)  # type: ignore[arg-type]
