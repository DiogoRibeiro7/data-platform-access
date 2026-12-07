# Changelog

All notable changes to this package are recorded here. Versions follow semantic versioning; before
1.0, a breaking change needs a new minor version.

## [Unreleased]

<!--
One marker per planned pull request: each records its changes below its own marker, so that
parallel pull requests never edit the same lines. The release pull request folds the entries
into the version's section (Added, Differs from data-platform-lab, Kept from data-platform-lab)
and removes the markers.
-->

<!-- A0 scaffold: packaging, CI, the dependency boundary; summarised at the release. -->

<!-- A1 cache, policy, result and errors: policy, cache, result, errors -->

- Added: `policy` - `Policy` with the six names of ADR 0006, parsed by exact name only;
  `offline` and `canonical` are implemented, and the others raise `PolicyNotSupported`, never
  lowered to another policy.
- Added: `cache` - `CacheConfig` (`DATA_PLATFORM_CACHE_DIR`, `DATA_PLATFORM_RAW_CACHE`,
  `DATA_PLATFORM_CURATED_CACHE`, per-kind limits and a total budget) and `Cache` (`lookup`,
  `store`, `resolve`, `usage`, `verify`, `invalidate`, `stats`), with `EntryKind` and
  `Fetcher`.
- Added: `result` - `RetrievalMetadata` (schema version 1, golden JSON) and `Retrieved[T]`.
- Added: `errors` - `AccessError`, `NotInCache`, `VerificationFailed`, `PolicyRefused`,
  `PolicyNotSupported` and `ResolutionError`, naming the policy and the locations tried, with
  the cause kept and the message sanitised.
- Kept from data-platform-lab: the raw (`sha256/<sha256>`) and curated (`catalog/v1|v2|v3`,
  `parquet/v1`) key layouts and temporary-file names, so existing caches are reused without a
  download; verification on every read; publication by hard link; a corrupt entry fails closed
  and is not deleted (ADR 0006 says to delete it), with `Cache.invalidate` as the only removal.
- Differs from data-platform-lab: raw objects are fsynced before the hard link as curated files
  are; one cache serves both areas, with sizes checked before any fetch and an optional total
  budget; `usage` and `verify` report the cache; errors are `AccessError`s naming the policy and
  the locations tried, rather than `RawDataError` or `ResearchDataError`.

<!-- A2 registry transport: transports.registry -->

- Added `transports.registry`: the public registry `DiogoRibeiro7/data` at pinned commits as a
  raw-file transport. `RegistryLocation` accepts only
  `https://raw.githubusercontent.com/DiogoRibeiro7/data/<40-hex commit>/datasets/<id>/...`;
  `RegistryTransport.open_reader` makes one `GET` per read with the User-Agent
  `data-platform-access`, refuses redirects, reads at most one byte past the pinned size and
  verifies the SHA-256 before it hands the bytes on, checks the size limit before any request,
  and retries only 429, 5xx and connection failures, against the same URL, four attempts at
  most. `registry_downloads` gives a materialisation report's registry downloads. Errors:
  `RegistryRefused`, `RegistryUnavailable`, `RegistryVerificationError`.
- Differs from Medium-Blog's public-registry transport (`scripts/research_data.py` at
  `df3517c`, whose behaviour it keeps, frozen by value; no code copied): the User-Agent, a
  60-second timeout instead of 300, its own size and SHA-256 verification, and a stricter URL
  check than the lab's (see PROVENANCE.md).
- Added the tests' network guard (`tests/support/network_guard.py`).

<!-- A3 contracts: contracts.article, contracts.raw, the article-data-v1 schema -->

- Added: `contracts.article` - article-data-v1 contracts: `read_contract`, `resolve_contract`,
  `ArticleContract` and `ArticleDependency`; the `article-data-v1` JSON schema as package data
  (`contracts/schemas/article-data-v1.schema.json`) and `docs/examples/article-data.example.json`.
- Added: `contracts.raw` - the public registry's canonical file-list contracts:
  `read_raw_contract`, `resolve_raw_contracts`, `RawContract` and `ContractFile`.
- Added: the dependency on `data-platform-lakehouse`, pinned by the full SHA of commit
  `b2eb75aea6f9e608ccf47caceb38fbce2d0ae54c` on its `main` branch, without extras; the release
  pull request switches it to the tag. `jsonschema` is a development dependency, for the schema
  tests only.
- Kept from data-platform-lab: both modules are its `research/contracts.py` and
  `research/raw_contracts.py`, copied: the same checks (the raw contracts' URL check included,
  so every contract the lab accepts parses here), error classes and messages (the lakehouse's
  `ResearchDataError` and `RawDataError`), report keys and their order (`r2_downloads` and the
  `r2` transport included), and `contract_sha256` as the SHA-256 of a contract's exact bytes;
  frozen against the lab in `tests/golden/lab-contracts-d8ad4d5.json`.
- Differs from data-platform-lab: the module docstring of `contracts.raw` names no consumer;
  the command-line glue that registers the contracts with the lab's commands stays in the lab.

<!-- A4 client: client, outputs -->

- Added: `client` - `DataClient` (`from_env`, `list`, `search`, `versions`, `describe`, `load`,
  `stream`, `resolve_contract`, and `cache`, `raw`, `archive`, `policy`,
  `require_least_privilege`), `ArchiveLocation` (`local(directory)` or `r2(...)`, the one
  curated archive) and `DatasetVersion`. Discovery goes through the lakehouse's `DataCatalog`
  over the verified cache; there is no "latest", and `load` needs the catalogue's full SHA-256.
  `offline` never constructs an archive store; `canonical` reads the cache, then the one archive,
  opened only when needed, at most once per call; other policies raise `PolicyNotSupported`.
- Added: the R2 archive is read through connectors' `curated-read` role; each archive read
  records `least_privilege`, and `require_least_privilege` (or
  `DATA_PLATFORM_REQUIRE_LEAST_PRIVILEGE=1`) refuses the publisher pair before any request.
  Legacy `DPL_S3_*` and `AWS_*` settings are never used. `from_env` also reads
  `DATA_PLATFORM_POLICY`, `DATA_PLATFORM_ARCHIVE` and `DATA_PLATFORM_ARCHIVE_ROOT`.
- Added: `outputs` - the outputs `arrow`, `batches`, `records`, `path`, `pandas` and `polars`
  (the last two through their extras, with a `DependencyError` naming the extra), filters
  compiled to `pyarrow.compute` expressions (no SQL) and column projection.
- Added: every table's size is checked against the cache's limit and budget, and its columns
  against the catalogue, before it is fetched; an article contract's tables together, after each
  Parquet pin is compared with its catalogue. Every result carries `RetrievalMetadata`
  (transport `cache` or `archive`).
- Added: the Scenario A acceptance test (`tests/acceptance/test_scenario_a.py`), on a v2
  archive built by the lakehouse's own code, locally and through `S3BlobStore` against an
  in-memory S3 client, with the metadata frozen in `tests/golden/scenario-a-v1.json`; the
  lab's generic-archive article test, which A3 left for this pull request.
- Changed: `data-platform-lakehouse` is pinned to commit
  `73645f40c92f6ac052813acc1686a0168b28322c` (its generic v2 archive); DuckDB is a development
  dependency, for the tests that build an archive.
- Differs from data-platform-lab: the lab's `research-data` command lists and loads through
  `DataCatalog` with the archive as its store; here the client verifies each catalogue into the
  cache itself (with the cache's limits) and gives `DataCatalog` the cache alone. The lab parses
  a catalogue before caching it; here a catalogue is cached once its SHA-256 is verified, and
  a catalogue the lakehouse cannot parse fails discovery and stays in the cache until
  `invalidate`.

<!-- A5 raw facade -->

- Added: `raw` - `RawFiles` (`resolve(sha256, size_bytes)`, `materialise(contracts,
  workspace)`), the raw-file facade over the verified cache and one explicitly selected
  transport, and `RawTransportFactory`, with `registry()` (the public registry, through
  `transports.registry`) and `mirror()` (the private raw mirror, through the lakehouse's
  `raw.cli.open_registry_mirror` with the `raw-mirror-read` role, legacy `AWS_*` credentials
  refused). No default transport; the selected one is built only on a miss under `canonical`,
  at most once per call, never under `offline`.
- Added: `materialise` runs `contracts.raw.resolve_raw_contracts` over a cache-backed adapter, so
  its report is the lab's, with `registry` as the public registry's transport and `r2` as the
  mirror's; `transports.registry.registry_downloads` of the report counts the registry's
  downloads. Every result carries `RetrievalMetadata` (transport `cache`, `registry` or
  `mirror`).
- Added: before any request, every file's URL is checked again with `RegistryLocation.from_url`
  (stricter than `contracts.raw`; refused, never normalised), the batch is checked and existing
  workspace files verified, and the objects to fetch are checked against the cache's raw limit
  and total budget. Every object is verified into the cache before anything is published, so
  the first failure leaves the workspace unchanged.
- Added: the Scenario J acceptance test (`tests/acceptance/test_scenario_j.py`), on a synthetic
  research project, and A2's frozen Medium-Blog materialisations run through `materialise`.
- Differs from data-platform-lab: the lab's resolver calls its mirror factory on each miss
  (its command memoises the factory) and copies each file into the workspace as soon as it is
  resolved; here the transport is built once per call and nothing is published until the
  whole batch is verified in the cache. The lab's command reads raw objects from the mirror or
  the cache only; the facade can also read the files of contracts from the public registry.

<!-- A6 partitions -->

- Added: `client.Tables`, as `DataClient.tables`, with `partitions(dataset, *, version,
  partition_set, values=(), output="arrow", policy=None)`: the selected partitions of a
  partitioned (catalogue v3) table, read through the lakehouse's `archive.partitioned`, with only
  the selected values' shards fetched, every shard and the partition set verified, and the shards
  concatenated into one Arrow table in the catalogue's order. The outputs are `arrow`, `batches`,
  `records`, `pandas` and `polars`; `path` is a `SelectionError`. The metadata is one
  `RetrievalMetadata` per shard.
- Added: the client's rules for partitions: `offline` constructs no store; `canonical` reads the
  cache, then the one archive, lazily, once per call; other policies are refused; a wrong
  version or partition set, an unknown value or a catalogue without the table fails before any
  shard is fetched; the selected shards are checked against the cache's limit and budget
  together before the first is fetched; nothing else is tried after a failure.
- Added: discovery shows partitioned tables: `list`, `search` and `versions` list `catalog/v3/`
  as well and return them after the v1 and v2 tables, as `DatasetVersion`s with
  `partition_set`, `partition_column` and `partition_values` (and `partitioned`, the lakehouse's
  entry). `load`, `stream` and `describe` refuse a version cached as a partitioned catalogue.
- Added: `outputs.read_shards`.
- Added: the Scenario E acceptance test (`tests/acceptance/test_scenario_e.py`), on a v3 archive
  built by the lakehouse's own code, locally and through `S3BlobStore` against an in-memory S3
  client, with the metadata frozen in `tests/golden/scenario-e-v1.json`.
- Changed: `data-platform-lakehouse` is pinned to its tag `v0.1.0` (commit
  `b7525fad71487fa66adbcddeb770595265974f38`, which adds `archive.partitioned`); nothing else in
  the lock moved.
- Differs from data-platform-lab: the lab's partitioned command loads through `PartitionCatalog`
  with the archive as its store, and returns the selection report with the shards' paths; here
  the client verifies the catalogue and every selected shard into the cache itself (with the
  cache's limits and budget), runs `PartitionCatalog.load` over the cache alone, and returns the
  rows as one Arrow table.

<!-- A7 placements, targets and router: placements, targets, router -->
