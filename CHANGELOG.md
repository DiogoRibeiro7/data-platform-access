# Changelog

All notable changes to this package are recorded here. Versions follow semantic versioning; before
1.0, a breaking change needs a new minor version.

## [Unreleased]

<!-- A11 project layout: raw -->

### Added

- `raw.ProjectLayout(project, flat=False)` and `RawFiles.materialise(..., layout=None)`. With a
  layout, every file of every contract goes to `<project>/data/<dataset>/<relative>` (its
  registry path below `datasets/<dataset>`), or to `<project>/data/<name>` when `flat`, instead
  of its contract's own `target`, so a project can read a shared contract whose target names
  another project. Only destinations move: the datasets, pins, sizes and registry paths are the
  contracts', the report and metadata keep their shape, and the cache and transports are
  unchanged, so nothing is downloaded twice. Refused before anything is requested or written,
  with a `ResolutionError` naming the contract and the file by position: a local alias, a
  destination that would leave the workspace, and two files at one destination, compared without
  case, with different pins. A project that is not one path segment that POSIX and Windows both
  keep as given (ASCII letters, digits, `-`, `_` and `.`; no trailing `.`; no Windows device
  name) is refused when the layout is made. Without a layout nothing changes. Scenario J gains
  a shared contract read in a project's layout, then `offline` from its workspace and the
  cache.

### Changed

- Requires `data-platform-lakehouse` 0.2.0, which requires `data-platform-connectors` 0.2.0, so
  the connectors pin moves to 0.2.0 (with its `s3` extra) as well; core stays at 0.2.0. No code
  changes: nothing access uses differs between the two versions of either package.

<!-- A7 placements, targets and router: placements, targets, router -->

### Added

- `data_platform_access.placements`: placement catalogues, catalogue manifest schema version 4
  (`catalog/v4/<sha256>.json`, ADR 0005). One names a v1 or v2 base catalogue by its identity and
  lists every table's locations, each exactly a logical `provider_id`, `engine`, `format`,
  `role` (`canonical` or `serving`) and `receipt` (the hash an independent verification found and
  a reference); it copies no base entry, so v1, v2 and the lakehouse's parsers are unchanged.
  `encode` is pure and deterministic; `read_manifest`, `bind` and `parse` check the identity, the
  manifest limit, the canonical form, every key and logical name (values shaped like URLs, hosts,
  buckets, account, project or key identifiers are refused), one canonical location per table
  with the table's Parquet SHA-256 as its receipt, and the base's tables and hashes. A
  `content_sha256` receipt is refused: neither a v1 nor a v2 catalogue records the canonical
  content hash; a serving copy of the Parquet artifact, with its SHA-256 as receipt, is
  supported.
- `data_platform_access.targets`: a location's provider ID resolved from local settings only
  (`DATA_PLATFORM_TARGETS`, `DATA_PLATFORM_TARGET_<PROVIDER>`: `local:<directory>`,
  `s3:curated-read` or `s3:curated-read:<PREFIX>`), when a location is first read and never
  before; a readers' extension point keyed by engine and format for A8 to A10, with the
  object-storage reader of Parquet artifacts (connectors' `resolve_object_store` with the
  `curated-read` role, or a local directory). Errors name settings, never their values.
- `data_platform_access.router`: the location a read may use under `offline`, `canonical`,
  `preferred` and `remote` (ADR 0006), through the reader, provider-registry, health (an input;
  unknown by default, and not healthy) and quota gates (connectors' `assess` and core's threshold
  policy: 95% refuses non-essential reads, 85% large ones, unknown usage is not zero), moving to
  another location only under `preferred` and after a failure, never to another version.
  `local` and `hybrid` stay `PolicyNotSupported`.
- `DataClient(router=...)` and `DataClient.router`; `load` and `stream` take a placement
  catalogue's identity as `version`, and `provider=` under `remote`; `from_env` gives the client
  a router when `DATA_PLATFORM_TARGETS` is set. The metadata names the location read (provider
  ID, role); its schema is unchanged. v1 and v2 versions read as before.
- `ROUTED_POLICIES` and `require_routed`, `EntryKind.CATALOGUE_V4` and `Cache.resolve_routed`,
  and `QuotaRefused`, a `PolicyRefused`.
- Scenarios G (relocation), H (provider failure) and I (quota) as acceptance tests.

<!-- A7b content hashes for serving copies: content, serving -->

- Placement catalogues record each table's canonical content hash, `content_sha256` (core's
  `canonical_sha256` over the canonical Parquet's column names and rows, the hash connectors'
  publication plans compute and their ledgers record): always written, `null` when the table
  records none, part of the canonical form and the identity, and required as soon as a location
  has a `content_sha256` receipt. This changes the version 4 shape before any release: a
  manifest without the key is refused. A7's refusal of every content receipt is replaced by
  rules: a content receipt only on a `serving` location whose format is not `parquet`, equal to
  the table's `content_sha256`; a `parquet` location keeps its `parquet_sha256` receipt.
  `TablePlacement.content_sha256` and `Placement.content_sha256`.
- `data_platform_access.content`: `content_sha256_of(source)`, `content_sha256_of_parquet(path,
  *, columns=None, rows=None)` (a path or verified bytes, read with connectors'
  `read_parquet_rows` as the lakehouse's `archive.source` reads it) and `parquet_rows`, for
  publishers and verification; `verify_rows(column_names, rows, expected)` and
  `ExpectedContent`, which check the declared columns in order, the row count, then the hash,
  and raise `VerificationFailed` naming the location by its logical names, never a host or a
  value; `ContentError`. Tested to agree with connectors' MySQL, document, MotherDuck and
  BigQuery publication plans through connectors' own code.
- `DataClient.verify_placements(version, *, policy=None)`: proves each recorded content hash
  against the table's canonical Parquet, read verified from the cache or its one canonical
  location under `offline` or `canonical` (every other policy is `PolicyNotSupported`), with the
  cache's limit and budget checked first; it reports per table (`verified` or `unrecorded`),
  fails on the first mismatch, never falls back to a serving copy or another version, and is
  never run by `load`.
- `data_platform_access.serving`: the contract of the serving readers of A8 to A10. `RowReader`
  (the whole table, read-only, as column names and rows) and `ServingTable`; `read_serving`,
  which checks the policy (`preferred` or `remote`) and the size and row limits
  (`MAX_SERVING_BYTES`, `MAX_SERVING_ROWS`) before reading, verifies the rows with
  `verify_rows`, and returns a `pyarrow.Table` in the declared column order and types, with
  filters and projections applied after verification and never pushed down; `check_limits`;
  `batches`. No reader is registered.
- `load` and `stream` read a serving copy with a content receipt as rows: when the router
  reaches one (under `preferred` or `remote`), the policy and limits are checked (the cache's
  Parquet limit, the serving row limit), the location's target is opened with `Targets.open`,
  the registered reader must be a `RowReader` (else a `ResolutionError`, before reading), and
  `read_serving` runs it with the call's policy, columns and filters; nothing is cached, and
  `stream` builds its batches from the verified table. `preferred` moves on after rows that do
  not verify or a reader error, `remote` does not, and `offline` and `canonical` never reach a
  serving copy; `output="path"` refuses one before anything is requested. Locations with a
  Parquet receipt are read as before. A8 to A10 only register a `ReaderSpec` whose factory
  returns a `RowReader`.
- `RetrievalMetadata.content_sha256` and metadata schema version 2 (`SCHEMA_VERSION` is 2,
  `SCHEMA_VERSIONS` is `(1, 2)`): a record of rows read from a serving copy and verified by
  their content hash carries it and is version 2, frozen in
  `tests/golden/retrieval-metadata-v2.json`; every other record is version 1, unchanged.
  `schema_version` is now derived from the record, and no longer a constructor argument (0.1.0
  accepted only `1` there).

<!-- A8 relational reads: relational -->

- `data_platform_access.relational`: the reader of serving copies in MySQL-protocol databases
  (TiDB, MySQL), engine `mysql` and format `table`, registered with `register_reader`.
  `MySQLTableReader` is the read-only mirror of connectors' MySQL publication `verify` gate: a
  read-only `MySQLClient` finds the ledger entry (`dpl_publications`) of exactly the table's
  `(dataset_id, parquet_sha256)` with `MySQLVerifier`, refuses one whose `content_sha256`, base
  catalogue (`catalog_sha256`, when the table carries one) or row count differs from the
  table's (`VerificationFailed`) or whose row count is over
  `MAX_SERVING_ROWS` (`PolicyRefused`), checks the copy's column type families against those
  connectors' `PublicationPlan` expects, all before any row is read, then reads the ledger's
  table whole with `MySQLVerifier.read_rows` in the declared column order, which A7b's
  `read_serving` verifies against the content hash. Its factory, `tidb_reader`, takes the target
  `tidb:reader` and resolves connectors' TiDB reader role from the environment only; `tidb:writer`
  and `tidb:admin`, and a reader user that is the writer's, are `TargetRefused`. Nothing is
  written.
- `DataClient.relational` and `Relational.select(dataset, *, version, columns=(), filters=(),
  limit=None, policy=None, provider=None)`: a table read as `load` reads it, through the same
  router and policies, returned as Arrow in one order whatever the location (every column,
  ascending, nulls last), with the projection, filters and `limit` applied after verification
  and never sent to the server.
- The `mysql` extra (PyMySQL, the driver of connectors' `mysql` extra, with its constraint;
  locked at 1.2.4). Connectors import it when a reader first connects; without it the reader's
  target is an error naming the extra.
- Scenario B as an acceptance test, against an in-memory MySQL-protocol server that connectors'
  own `publish` writes to; and a `Relational integration` workflow that runs it against a
  `mysql:8.4` service container with a `SELECT`-only reader identity, skipped elsewhere.

<!-- A9 document reads: documents -->

- `data_platform_access.documents`: verified reads of a table's MongoDB serving copy (engine
  `mongodb`, format `documents`), the one connectors' document publication writes. The reader,
  `MongoRowReader`, is registered with `register_reader` for that engine and format and the
  `document-store` capability; its target is `DATA_PLATFORM_TARGET_<PROVIDER>=mongodb:reader`,
  with connectors' MongoDB settings resolved from the client's environment only (no settings
  file, no legacy name) when the location is about to be read. `read_documents` mirrors
  connectors' `verify` gate, read-only: the ledger entry of exactly the table's pin (content,
  base catalogue, document count, collection; the collection comes from the ledger), the
  collection's validator against the contract, the count against the limit and the declared
  rows, all before any document is read; then every document, one more than counted refused,
  each converted back to a row by core's `DocumentContract`, verified whole against the
  content hash. `least_privilege` is false with connectors' one database user (and refused when
  least privilege is required), none without one.
- `client.documents.find(dataset, *, version, filter=None, projection=None, limit=100,
  page_token=None, policy=None, provider=None) -> Retrieved[DocumentPage]`: a page of a pinned
  table's documents, in key order, the same whichever location served them (the MongoDB serving
  copy through the router under `preferred` and `remote`, the canonical Parquet under
  `canonical` and `offline`). The filter (equality on declared columns), the projection and the
  page are applied after verification and never sent to the server; query operators (`$`, `.`)
  are refused before anything is read. Page tokens are opaque, bound to the dataset, version,
  filter and projection, and hold no host, collection or credential. `DocumentPage`
  (`documents`, `next_page_token`, `total`).
- `ServingTable.keys` (the base entry's grain, filled by `ServingTable.of`), which a document
  contract needs; the ledger's `catalog_sha256` is checked against A10a's
  `ServingTable.catalog_sha256`.
- The `mongodb` extra (PyMongo `>=4.10,<5.0`, connectors' constraint), reached only through
  connectors' store; without it, building the reader raises `DependencyError` naming
  `data-platform-access[mongodb]`.
- Scenario C as an acceptance test, against a recording in-memory server and connectors' own
  `publish`, and a CI job that runs connectors and access against a `mongo:7` service container
  (`tests/integration`, marked `mongodb_service`, skipped elsewhere).

<!-- A10a analytical serving reads: analytical -->

- `data_platform_access.analytical`: the `RowReader` of analytical serving copies (engine
  `duckdb`, format `table`), registered on import (`READER`, capability `columnar-analytics`),
  with two target kinds: `duckdb:<path>`, a local DuckDB database file opened read-only through
  connectors' `local_connector(path, read_only=True)` (extensions neither loaded nor installed,
  configuration locked), and `motherduck:reader`, connectors' MotherDuck settings from the
  environment connected in SaaS mode; any other MotherDuck argument is refused, and MotherDuck is
  refused when least privilege is required (connectors documents no read-only token). Every read
  runs one read-only, select-only session: the ledger entry (`dpl_publications`) for exactly the
  pinned dataset ID and Parquet SHA-256, never the newest (`latest_accepted` is not used); its
  content hash, base catalogue and row count; the table's columns and types against connectors'
  `TablePlan.columns` (`declared_types`); the limits and the table's row count, all before any
  row is read; then the whole table in the declared column order, which `read_serving` verifies
  with `verify_rows`. Nothing is written. Errors name settings and logical names, never a path,
  database or token. `AnalyticalReader`, `analytical_reader`, `declared_types`.
- `ServingTable.catalog_sha256`: the base catalogue's identity, set by `ServingTable.of`, so that
  a reader can check the catalogue its provider's ledger records; `None` by default.
- The `duckdb` extra: `duckdb` >=2.0.1,<3.0, what connectors' `duckdb` extra installs (already
  locked at 2.0.1 for the tests). MotherDuck needs no other package.
- Scenario D as an acceptance test: tables published by connectors' own MotherDuck publication
  into a local DuckDB file, read under `remote` and `preferred` and equal to the canonical read;
  a changed cell, a dropped column and a ledger content mismatch refused.

<!-- A10b federated queries: analytics -->

- `client.analytics.query(sql, *, datasets, limits=QueryLimits(), policy=None)`
  (`data_platform_access.analytics`, ADR 0007 phase 1): one `SELECT` over pinned datasets in a
  fresh in-memory DuckDB that is locked down before anything is registered (external access,
  extension auto-install and auto-load, community and unsigned extensions, persistent secrets and
  Python replacement scans off; memory, threads and temporary disk from the limits; configuration
  locked, then read back). Each dataset is a `DatasetRef(dataset, version, columns=(),
  provider=None)` under a lowercase identifier alias, read once through `load` under the query's
  policy and registered, never interpolated. The statement is checked by DuckDB's own parser
  before any dataset is read: one statement of type `SELECT`, whose parse tree holds only select
  nodes, reads only its aliases and its own CTEs, calls no table function but `range`,
  `generate_series`, `unnest`, `json_each` and `json_tree`, and no `current_setting` or `getenv`.
  The value is a `pyarrow.Table`; the metadata is each alias's input record, in alias order.
- `QueryLimits` (`max_input_rows`, `max_input_bytes`, `max_result_rows`, `memory_limit`,
  `threads`, `max_temp_bytes`, `timeout_seconds`; conservative defaults) and `QueryRefused` (an
  `AccessError` with `limit`), which names the limit or the rule, never the SQL text or a path.
  The input limits are checked from the pins before any fetch and again on the tables read; the
  result is fetched to one row over its limit and refused, never truncated; a timer interrupts a
  statement past its wall time.
- The `local` policy is implemented: every read under it is the read under `canonical` (the
  cache, then the one canonical location or the selected raw transport), with records naming
  `local`, and a federated query under it runs locally. The router no longer refuses it;
  `CANONICAL_READS`. `hybrid` stays `PolicyNotSupported`.
- ADR 0007's assumption (a registered Arrow table stays queryable with external access disabled
  and the configuration locked) is verified on DuckDB 2.0.1 by a test, and from the wheel in CI.
- Scenario F's offline part as an acceptance test: two tables of the fixture archive joined
  under `local`, and a serving copy read through A7b's fake `RowReader` joined with a canonical
  table under `preferred` and `remote`.
- The `duckdb` extra (A10a's) now also enables federated queries; CI installs the wheel with it.

<!-- A12 serving readers' consistency: relational, documents, client -->

### Changed

**A12: serving readers' consistency.** The serving readers of A8 (MySQL, TiDB), A9 (MongoDB) and
A10a (DuckDB, MotherDuck) now follow one rule in three edge cases, and `verify_placements` takes
`local`:

- A missing driver: building A9's reader without PyMongo (`documents.mongodb_reader`,
  `require_driver`) raises a `TargetError` naming `data-platform-access[mongodb]`, no longer
  DataExcept's `DependencyError`, as A8 does for PyMySQL and A10a for DuckDB. The client reports
  it as a location with no usable target (`ResolutionError`), so `preferred` moves on to the next
  location (the canonical Parquet) and `remote` fails naming the extra; the `DependencyError`
  propagated under every policy. A10b's `analytics` query, which is not a serving reader and has
  no location to move on to, keeps its `DependencyError` for a missing DuckDB.
- A `ServingTable` that names no base catalogue (`catalog_sha256` is `None`, which
  `ServingTable.of` never gives): A8 (`relational.accepted_entry`), A9
  (`documents.read_documents`) and A10a (`AnalyticalReader.read_rows`) refuse it as
  `VerificationFailed` before anything is read (no connection, statement or ledger query), with
  one reason: the table names no base catalogue, so the ledger's catalogue cannot be checked. A8
  read such a table, checking only its Parquet pin, content hash and row count; A9 refused it as
  `ResolutionError`, which it still raises for a table without a key; A10a refused it only after
  its ledger lookup.
- No ledger entry for the pin: A9 (`documents.read_documents`) raises `ResolutionError`, as A8
  and A10a do, no longer `VerificationFailed`: the copy cannot be located. Only the pin's entry
  is asked for; `preferred` moves on to the next location and `remote` fails, as for A8. An
  entry that exists but disagrees (another pin, content hash, catalogue, dataset, count or
  validator) stays `VerificationFailed`.
- `DataClient.verify_placements(version, policy="local")`: `local` reads exactly as `canonical`
  (`CANONICAL_READS`), so it proves the same canonical Parquet from the cache, then the one
  canonical location, with the cache's limit and budget checked first; its report and records
  name `local`. `preferred`, `remote` and `hybrid` stay `PolicyNotSupported`.
- Docstrings and the README name `local` wherever A8's and A9's reads of the canonical Parquet are
  described, and the README's serving-copies section gains "What every serving reader does": a
  missing driver, no base catalogue identity, a ledger entry for another pin, the limits and a
  changed copy, with the error and what `preferred` and `remote` do.

## [0.1.0] - 2026-12-07

First version: the retrieval policies and the verified cache, the public-registry transport for
raw files, the raw-file and article-data contracts, the data client (discovery, `load`, `stream`
and the conversions to each output), raw files by SHA-256 and by contract, and partitioned
tables, with Scenarios A, E and J of the extraction plan as acceptance tests. It is new code that
keeps the behaviour of `data-platform-lab` at commit `d8ad4d5172dd04691b3c634fe0d9690c249b4dc3`
where the lab had one, the cache layouts and the contracts frozen against the lab's own code;
only the two contract modules are copied from the lab. The public-registry transport keeps the
behaviour of the Medium-Blog repository's, frozen by value, and copies none of its code (see
[PROVENANCE.md](PROVENANCE.md)). Requires `data-platform-core` 0.2.0, `data-platform-connectors`
0.1.0 with its `s3` extra and `data-platform-lakehouse` 0.1.0 without extras, each by Git tag,
DataExcept 1.2.0 and pyarrow (>=17.0.0); pandas and polars are optional extras (`pandas`,
`polars`). Access 0.1.0 pairs with lakehouse 0.1.0, which requires connectors 0.1.0; the move to
connectors 0.2.0 comes with access 0.2.0, after lakehouse 0.2.0. Placements, targets and the
router (A7) are not in this version.

### Added

- The `data_platform_access` package with its subpackages `contracts` and `transports`, and
  `py.typed`; the `pandas` and `polars` extras. `tests/test_dependency_boundary.py` parses every
  module and refuses any import outside the README's rules: pandas and polars only in the
  modules of their extras, network clients only in `transports`, boto3 only through connectors,
  no import of the lab, pipelines, the registry's code or the deployment package, no relative
  import, and package `__init__` modules that import nothing. `tests/test_package.py` checks the
  version, the requirements and extras, the core and connectors pins agreeing with connectors'
  and the lakehouse's, the locked pyarrow and every module importing with no optional library
  or network client loaded.
- CI on Python 3.11 to 3.14 (Linux, and Windows at both ends), a clean wheel install without
  extras and with each of `pandas` and `polars`, and a pinned gitleaks scan.
- `policy`: `Policy` with the six names of ADR 0006, parsed by exact name only; `offline` and
  `canonical` are implemented, and the others raise `PolicyNotSupported`, never lowered to
  another policy.
- `cache`: `CacheConfig` (`DATA_PLATFORM_CACHE_DIR`, `DATA_PLATFORM_RAW_CACHE`,
  `DATA_PLATFORM_CURATED_CACHE`, per-kind limits and a total budget) and `Cache` (`lookup`,
  `store`, `resolve`, `usage`, `verify`, `invalidate`, `stats`), with `EntryKind` and
  `Fetcher`.
- `result`: `RetrievalMetadata` (schema version 1, golden JSON) and `Retrieved[T]`.
- `errors`: `AccessError`, `NotInCache`, `VerificationFailed`, `PolicyRefused`,
  `PolicyNotSupported` and `ResolutionError`, naming the policy and the locations tried, with
  the cause kept and the message sanitised.
- `transports.registry`: the public registry `DiogoRibeiro7/data` at pinned commits as a
  raw-file transport. `RegistryLocation` accepts only
  `https://raw.githubusercontent.com/DiogoRibeiro7/data/<40-hex commit>/datasets/<id>/...`;
  `RegistryTransport.open_reader` makes one `GET` per read with the User-Agent
  `data-platform-access`, refuses redirects, reads at most one byte past the pinned size and
  verifies the SHA-256 before it hands the bytes on, checks the size limit before any request,
  and retries only 429, 5xx and connection failures, against the same URL, four attempts at
  most. `registry_downloads` gives a materialisation report's registry downloads. Errors:
  `RegistryRefused`, `RegistryUnavailable`, `RegistryVerificationError`.
- The tests' network guard (`tests/support/network_guard.py`).
- `contracts.article`: article-data-v1 contracts: `read_contract`, `resolve_contract`,
  `ArticleContract` and `ArticleDependency`; the `article-data-v1` JSON schema as package data
  (`contracts/schemas/article-data-v1.schema.json`) and `docs/examples/article-data.example.json`.
- `contracts.raw`: the public registry's canonical file-list contracts: `read_raw_contract`,
  `resolve_raw_contracts`, `RawContract` and `ContractFile`.
- `client`: `DataClient` (`from_env`, `list`, `search`, `versions`, `describe`, `load`,
  `stream`, `resolve_contract`, and `cache`, `raw`, `archive`, `policy`,
  `require_least_privilege`), `ArchiveLocation` (`local(directory)` or `r2(...)`, the one
  curated archive) and `DatasetVersion`. Discovery goes through the lakehouse's `DataCatalog`
  over the verified cache; there is no "latest", and `load` needs the catalogue's full SHA-256.
  `offline` never constructs an archive store; `canonical` reads the cache, then the one archive,
  opened only when needed, at most once per call; other policies raise `PolicyNotSupported`.
- The R2 archive is read through connectors' `curated-read` role; each archive read records
  `least_privilege`, and `require_least_privilege` (or
  `DATA_PLATFORM_REQUIRE_LEAST_PRIVILEGE=1`) refuses the publisher pair before any request.
  Legacy `DPL_S3_*` and `AWS_*` settings are never used. `from_env` also reads
  `DATA_PLATFORM_POLICY`, `DATA_PLATFORM_ARCHIVE` and `DATA_PLATFORM_ARCHIVE_ROOT`.
- `outputs`: the outputs `arrow`, `batches`, `records`, `path`, `pandas` and `polars` (the last
  two through their extras, with a `DependencyError` naming the extra), filters compiled to
  `pyarrow.compute` expressions (no SQL) and column projection.
- Every table's size is checked against the cache's limit and budget, and its columns against
  the catalogue, before it is fetched; an article contract's tables together, after each Parquet
  pin is compared with its catalogue. Every result carries `RetrievalMetadata` (transport
  `cache` or `archive`).
- `raw`: `RawFiles` (`resolve(sha256, size_bytes)`, `materialise(contracts, workspace)`), the
  raw-file facade over the verified cache and one explicitly selected transport, and
  `RawTransportFactory`, with `registry()` (the public registry, through
  `transports.registry`) and `mirror()` (the private raw mirror, through the lakehouse's
  `raw.cli.open_registry_mirror` with the `raw-mirror-read` role, legacy `AWS_*` credentials
  refused). No default transport; the selected one is built only on a miss under `canonical`,
  at most once per call, never under `offline`.
- `materialise` runs `contracts.raw.resolve_raw_contracts` over a cache-backed adapter, so its
  report is the lab's, with `registry` as the public registry's transport and `r2` as the
  mirror's; `transports.registry.registry_downloads` of the report counts the registry's
  downloads. Every result carries `RetrievalMetadata` (transport `cache`, `registry` or
  `mirror`).
- Before any request, every file's URL is checked again with `RegistryLocation.from_url`
  (stricter than `contracts.raw`; refused, never normalised), the batch is checked and existing
  workspace files verified, and the objects to fetch are checked against the cache's raw limit
  and total budget. Every object is verified into the cache before anything is published, so
  the first failure leaves the workspace unchanged.
- `client.Tables`, as `DataClient.tables`, with `partitions(dataset, *, version,
  partition_set, values=(), output="arrow", policy=None)`: the selected partitions of a
  partitioned (catalogue v3) table, read through the lakehouse's `archive.partitioned`, with only
  the selected values' shards fetched, every shard and the partition set verified, and the shards
  concatenated into one Arrow table in the catalogue's order. The outputs are `arrow`, `batches`,
  `records`, `pandas` and `polars`; `path` is a `SelectionError`. The metadata is one
  `RetrievalMetadata` per shard.
- The client's rules for partitions: `offline` constructs no store; `canonical` reads the
  cache, then the one archive, lazily, once per call; other policies are refused; a wrong
  version or partition set, an unknown value or a catalogue without the table fails before any
  shard is fetched; the selected shards are checked against the cache's limit and budget
  together before the first is fetched; nothing else is tried after a failure.
- Discovery shows partitioned tables: `list`, `search` and `versions` list `catalog/v3/` as
  well and return them after the v1 and v2 tables, as `DatasetVersion`s with `partition_set`,
  `partition_column` and `partition_values` (and `partitioned`, the lakehouse's entry). `load`,
  `stream` and `describe` refuse a version cached as a partitioned catalogue.
- `outputs.read_shards`.
- The acceptance tests, each with the network guard allowing nothing:
  - Scenario A (`tests/acceptance/test_scenario_a.py`), on a v2 archive built by the
    lakehouse's own code, locally and through `S3BlobStore` against an in-memory S3 client,
    with the metadata frozen in `tests/golden/scenario-a-v1.json`; with it, the lab's
    generic-archive article test (`tests/test_contracts_article_generic.py`);
  - Scenario J (`tests/acceptance/test_scenario_j.py`), on a synthetic research project, and
    the frozen Medium-Blog materialisations of `transports.registry`'s tests run through
    `materialise`;
  - Scenario E (`tests/acceptance/test_scenario_e.py`), on a v3 archive built by the
    lakehouse's own code, locally and through `S3BlobStore` against an in-memory S3 client,
    with the metadata frozen in `tests/golden/scenario-e-v1.json`.
- Dependencies: `data-platform-lakehouse` by its tag `v0.1.0` (commit
  `b7525fad71487fa66adbcddeb770595265974f38`, which adds `archive.partitioned`), without extras.
  `jsonschema` (for the schema tests only) and DuckDB (for the tests that build an archive) are
  development dependencies.

### Differs from data-platform-lab

- The cache: raw objects are fsynced before the hard link as curated files are; one cache
  serves both areas, with sizes checked before any fetch and an optional total budget; `usage`
  and `verify` report the cache; errors are `AccessError`s naming the policy and the locations
  tried, rather than `RawDataError` or `ResearchDataError`.
- `contracts.raw`: the module docstring names no consumer; the command-line glue that registers
  the contracts with the lab's commands stays in the lab.
- The client: the lab's `research-data` command lists and loads through `DataCatalog` with the
  archive as its store; here the client verifies each catalogue into the cache itself (with the
  cache's limits) and gives `DataCatalog` the cache alone. The lab parses a catalogue before
  caching it; here a catalogue is cached once its SHA-256 is verified, and a catalogue the
  lakehouse cannot parse fails discovery and stays in the cache until `invalidate`.
- The raw facade: the lab's resolver calls its mirror factory on each miss (its command
  memoises the factory) and copies each file into the workspace as soon as it is resolved; here
  the transport is built once per call and nothing is published until the whole batch is
  verified in the cache. The lab's command reads raw objects from the mirror or the cache only;
  the facade can also read the files of contracts from the public registry.
- Partitioned tables: the lab's partitioned command loads through `PartitionCatalog` with the
  archive as its store, and returns the selection report with the shards' paths; here the
  client verifies the catalogue and every selected shard into the cache itself (with the
  cache's limits and budget), runs `PartitionCatalog.load` over the cache alone, and returns the
  rows as one Arrow table.

### Kept from data-platform-lab

- The raw (`sha256/<sha256>`) and curated (`catalog/v1|v2|v3`, `parquet/v1`) key layouts and
  temporary-file names, so existing caches are reused without a download; verification on every
  read; publication by hard link; a corrupt entry fails closed and is not deleted (ADR 0006 says
  to delete it), with `Cache.invalidate` as the only removal.
- `contracts.article` and `contracts.raw` are its `research/contracts.py` and
  `research/raw_contracts.py`, copied: the same checks (the raw contracts' URL check included,
  so every contract the lab accepts parses here), error classes and messages (the lakehouse's
  `ResearchDataError` and `RawDataError`), report keys and their order (`r2_downloads` and the
  `r2` transport included), and `contract_sha256` as the SHA-256 of a contract's exact bytes;
  frozen against the lab in `tests/golden/lab-contracts-d8ad4d5.json`.

### Differs from Medium-Blog

- `transports.registry` keeps the behaviour of Medium-Blog's public-registry transport
  (`scripts/research_data.py` at `df3517c`), frozen by value, with no code copied. It differs
  in the User-Agent, a 60-second timeout instead of 300, its own size and SHA-256 verification,
  and a stricter URL check than the lab's (see PROVENANCE.md).
