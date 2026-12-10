# Provenance

This repository starts with a fresh history
([ADR 0003](https://github.com/DiogoRibeiro7/data-platform-lab/blob/main/docs/architecture/adr/0003-extraction-without-history-rewrite.md)).
Most of the package is new code; every file extracted from another repository comes from one
commit of that repository, whose full history stays there unmodified.

- Source repository: <https://github.com/DiogoRibeiro7/data-platform-lab>
- Source commit: `d8ad4d5172dd04691b3c634fe0d9690c249b4dc3` (`main`, "Merge pull request #180
  from DiogoRibeiro7/refactor/parquet-row-reader", 2026-12-07)
- Licence: MIT at extraction, with the source repository's copyright notice; the PolyForm
  Noncommercial License 1.0.0 since 2026-12-10 ([LICENSE](LICENSE)). Releases up to and
  including `v0.3.0` remain available under the MIT License.
- Depends on: `data-platform-core` `v0.2.1` and `data-platform-connectors` `v0.2.1` (with its
  `s3` extra; `v0.1.0` in access 0.1.0, `v0.2.0` in access 0.2.0 and 0.3.0), which requires the
  same core tag.
  `data-platform-lakehouse` is added by the first pull request that uses it (A3), and pinned by
  its tag (`v0.1.0` since A6, in access 0.1.0; `v0.2.0` since the pin move below, in access
  0.2.0; `v0.3.0` in access 0.3.0; `v0.3.1` in access 0.3.1), which requires the same core and
  connectors tags.
- Second source, for A2 only: <https://github.com/DiogoRibeiro7/Medium-Blog> (see
  [A2](#a2-registry-transport)).

Treatments:

- **copied** - the file is byte-for-byte the original except on import lines, where
  `data_platform_lab` modules became the `data_platform_core`, `data_platform_connectors`,
  `data_platform_lakehouse` or `data_platform_access` module that the pull request's section
  lists, and Ruff's import sorting regrouped them (they are third-party packages here);
- **slice** - the named definitions are copied byte-for-byte from the original, in their original
  order; the differences are listed;
- **adapted** - derived from the original, with the changes described;
- **new** - written for this repository;
- **planned** - not here yet: the pull request named in the section brings it.

The modules arrive in one pull request per area. Each section below belongs to one pull request,
which replaces its own "planned" rows with what it did and adds its import mapping, tests and
documents; no pull request edits another's section. Paths on the right are relative to the source
repository.

## A0: scaffold

### Repository files

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `LICENSE` | `LICENSE` | copied unchanged (bootstrap commit) |
| `.gitignore` | - | bootstrap commit, unchanged |
| `README.md` | - | new (the bootstrap commit's paragraph, rewritten): purpose, principles, import direction, extras, one module subsection per planned pull request |
| `CHANGELOG.md` | - | new: an empty `[Unreleased]` section with one marker per planned pull request |
| `PROVENANCE.md` | - | new: this file, with one section per planned pull request |
| `pyproject.toml` | `python/pyproject.toml` | adapted: the same Poetry, pytest, Ruff and mypy settings, Python range and `DataExcept`, `pytest`, `ruff` and `mypy` constraints; new name, and the core and connectors dependencies by Git tag. `pyarrow` is required, with connectors' constraint `>=17.0.0` (the lab gets pyarrow through pyiceberg's `pyarrow` extra, which requires it). New: the `pandas` (`>=2.2,<4.0`) and `polars` (`>=1.0,<3.0`) extras; the lab declares neither |
| `poetry.lock` | - | new; pyarrow 26.0.1, the version in the lab's `python/poetry.lock` |
| `.github/workflows/ci.yml` | - | new, after `data-platform-connectors`' (checks on Python 3.11 to 3.14, Linux and Windows; a clean wheel install without extras and with each of `pandas` and `polars`), with one section per planned pull request in the import check |
| `.github/workflows/secret-scan.yml` | `.github/workflows/secret-scan.yml` | adapted, identical to `data-platform-connectors`': pinned, checksum-verified gitleaks over the commits of each change |
| `.gitleaks.toml` | `.gitleaks.toml` | adapted: default rules only, as in `data-platform-core` and `data-platform-connectors`; the lab's allowlist covers `.env` templates, which this repository does not have |

### Package: `src/data_platform_access`

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `__init__.py` | - | new: package docstring (which lists the subpackages) and `__version__` |
| `py.typed` | - | new: PEP 561 marker |
| `contracts/__init__.py`, `transports/__init__.py` | - | new: a one-line docstring each, nothing else |

### Tests: `tests`

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `test_dependency_boundary.py` | - | new, after `data-platform-connectors`': the standard library, core, connectors, the lakehouse, DataExcept and pyarrow everywhere; pandas and polars only in the modules of their extras (`OPTIONAL_IMPORTS`, keyed by module, with one section per planned pull request); network clients (`urllib.request`, `http.client`, `requests`, `httpx`, `urllib3`, `aiohttp`) only in `transports`; boto3 only through connectors; the lab, pipelines, the registry's code, the deployment package and relative imports refused; package `__init__` modules import nothing (`INIT_IMPORTS` holds the planned exceptions) |
| `test_package.py` | - | new, after `data-platform-connectors`': version, the core, connectors, DataExcept and pyarrow requirements, the core pin agreeing with the one connectors requires, the two extras' requirement strings, the locked pyarrow version, every module imports, with no optional library or network client loaded and with none installed |

## A1: cache, policy, result and errors

New code. The cache keeps the key layouts of the lab's raw and curated caches, so that existing
caches are reused without a download. No lab code is copied: the layouts, temporary-file names
and verification rules were read from the source commit and are checked against a cache the
lab's own code wrote.

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `src/data_platform_access/policy.py` | - | new: `Policy` with the six names of ADR 0006 (`docs/architecture/adr/0006-retrieval-policies-and-cache.md`), `DEFAULT_POLICY`, `SUPPORTED_POLICIES`, `parse_policy` (exact names only) and `require_supported` |
| `src/data_platform_access/cache.py` | `python/src/data_platform_lab/research/raw.py` (`RawPin.key`, `RawResolver`, `verify_raw_stream`), `python/src/data_platform_lab/research/catalog.py` (`_catalog_key`, `_artifact_key`, `_cache_write`, `DataCatalog._cache_path`, `_get_manifest` and `load`, `MAX_MANIFEST`, `MAX_ARTIFACT`), `python/src/data_platform_lab/research/partitioned.py` (`_manifest_key`) | new, with the lab's behaviour: the keys `sha256/<sha256>`, `catalog/v1/`, `catalog/v2/` and `catalog/v3/<sha256>.json` and `parquet/v1/<sha256>.parquet`; temporary files in the entry's directory named as the lab names them (`NamedTemporaryFile`'s `tmp` prefix for raw objects, `mkstemp(prefix=".research-")` for curated files); a cached entry re-hashed on every read, a symbolic link or non-file refused, the root-escape check; bytes verified before the hard link, an entry another writer linked first re-verified; a corrupt entry failing closed and never replaced; catalogue and Parquet limits of 1 MiB and 64 MiB. Differs: raw objects are fsynced before the link (the lab's `RawResolver` does not fsync; its catalogue does); one `Cache` serves both areas, with `CacheConfig.from_env` locating them; pins are checked against per-kind limits and an optional total budget before any fetch; the location read on a miss is a `Fetcher` the caller supplies, under a `Policy`; `usage`, `verify`, `invalidate` and `stats` are new; errors are the `errors` module's |
| `src/data_platform_access/result.py` | - | new: `RetrievalMetadata` and `Retrieved`, after the extraction plan's API sketch, with every field validated. Differs from the sketch: fields are keyword-only, and `dataset_id` may be `None`, for a raw object resolved by its SHA-256 alone |
| `src/data_platform_access/errors.py` | - | new: `AccessError` and its subclasses, and `sanitise` for messages |

Tests:

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `tests/test_policy.py`, `tests/test_errors.py`, `tests/test_result.py`, `tests/test_cache.py` | - | new. `test_cache.py` blocks sockets and has one section per rule: no silent upstream fallback, no version substitution, no switch of location after a failure, every read verified, corrupt entries failing closed, atomic writes, limits before any fetch, sanitised errors |
| `tests/golden/retrieval-metadata-v1.json` | - | new: the `describe()` record of three example retrievals (an offline cache hit, a canonical archive read, a raw object from the registry), compared byte for byte; `tests/golden/.gitattributes` keeps its line endings unconverted |
| `tests/test_lab_compatibility_cache.py` | - | new: byte-equality with the lab's caches. With sockets blocked, access reads every entry of the fixture below as a cache hit under `offline` and `canonical` with no fetcher opened, also through `DATA_PLATFORM_RAW_CACHE` and `DATA_PLATFORM_CURATED_CACHE`; access writes the same paths and bytes; its temporary names follow the lab's; and the lab's leftover temporary files are reported, not read. Frozen from the lab: the relative paths, sizes and SHA-256s of the fixture, the outputs of `RawPin.key`, `_catalog_key` (v1 and v2), `partitioned._manifest_key` and `_artifact_key`, `MAX_MANIFEST` and `MAX_ARTIFACT`, and the temporary names the lab hard-linked from |
| `tests/fixtures/lab_cache_d8ad4d5/raw/`, `tests/fixtures/lab_cache_d8ad4d5/curated/` | written by `python/src/data_platform_lab/research/raw.py` and `research/catalog.py` | generated: a cache populated by the lab's own code at the source commit (a `git archive` export of `python/src`, with DataExcept 1.2.0, core v0.2.0 and connectors v0.1.0) on Python 3.11, 3.12, 3.13 and 3.14, which wrote identical trees: `RawResolver.resolve` of two example raw objects from an in-memory mirror, and `publish_catalogue` of a v2 generic Silver catalogue (one table) and a v1 `ons-pay` catalogue (three tables) into a `LocalBlobStore`, then `DataCatalog.list` and `load` of one table of each. Six files, byte for byte as written; every input is a neutral example (an example registry commit, `example.org` URLs, opaque example Parquet bytes). `.gitattributes` there keeps their line endings unconverted |

## A2: registry transport

New code. The transport replaces the public-registry transport of the Medium-Blog research
repository and behaves like it, but none of that repository's code, comments or docstrings is
copied: its `LICENSE` is the Apache License 2.0 (GitHub's licence detection, checked on
2026-12-07) while this package was MIT at the time (PolyForm Noncommercial 1.0.0 since
2026-12-10), and the copyright holder has not yet decided whether its code may be reused
here. Medium-Blog's behaviour was frozen by value instead, by running its functions on shared
cases. The URL and path checks adapt the lab's (same copyright holder; MIT at the time).

- Medium-Blog commit: `df3517ccc278588d742f2944983417a479074414` (`main`, "Rebuild the Projects
  list in README.md", 2026-12-06), run with the lab's `research/raw.py` and
  `research/raw_contracts.py` at the source commit above (identical at `1312d5f`, the lab commit
  Medium-Blog's workflows pin).
- Paths in the second column are Medium-Blog's (`MB:`) or the source repository's.

| File here | Original path | Treatment |
|---|---|---|
| `src/data_platform_access/transports/registry.py` | `MB:scripts/research_data.py` (lines 39, 91-165, 206-211) | new; behaviour matches Medium-Blog `scripts/research_data.py` at `df3517c`; no code copied (licence decision pending). The same URL for each pinned file (`quote(path, safe="/")` after the commit), the first location kept for bytes selected twice and two sizes for one digest refused, one `GET` with `Accept-Encoding: identity`, redirects refused, retries of the same URL only for 429, 5xx and connection failures (four attempts, waiting 1, 2 and 4 seconds), the `registry_downloads` arithmetic. Differences: the User-Agent `"Medium-Blog reproducibility"` became `data-platform-access`; the timeout is 60 seconds per connection or read, not 300; the transport reads at most one byte past the pinned size and verifies the size and SHA-256 itself before it hands the bytes on (Medium-Blog leaves that to the lab's resolver); a status other than 200 or a final URL other than the pinned one fails as before, and so do a `Content-Length` that disagrees with the pin, an unreadable one, and a content encoding; errors carry no underlying exception; `registry_downloads` checks its counts |
| `src/data_platform_access/transports/registry.py` | `python/src/data_platform_lab/research/raw_contracts.py` (lines 16-18, 34-52, 115-126) | adapted: the registry name and the commit and dataset patterns (lines 16-18) are the lab's; the URL conditions of `read_raw_contract` (lines 115-126) and the segment rules of `_relative` (lines 34-52) are rewritten as `RegistryLocation` and `_unsafe_segment`, with the same rules for paths and these stricter ones for URLs: the exact spelling `https://raw.githubusercontent.com/DiogoRibeiro7/data/` (no uppercase scheme, no leading whitespace), no `?` or `#` at all (the lab allows an empty query or fragment), no tab or line feed (the lab's URL parser drops them), and the owner, repository and commit read as spelled, not percent-decoded |
| `tests/test_transports_registry.py` | - | new: locations (canonical URLs, decoding, every refused URL form, refusals that do not repeat the input), selected files, reads (request, User-Agent, verified bytes, the raw-mirror shape, empty and spooled files, unselected keys, the size limit before any request, conflicting pins, one location per digest), redirects (raised and returned, through urllib's own opener with a stand-in HTTPS handler, and the default opener reaching only the registry host under the network guard), size and digest (one byte past the pin at most, announced lengths, short bodies, tampered bytes never handed on, encodings, statuses), the bounded retry, settings and the download arithmetic; every test runs with sockets blocked |
| `tests/test_medium_blog_compatibility_registry.py` | `MB:scripts/research_data_tests/test_research_data.py` (line 45, `test_shared_cache_and_explicit_public_transport`) | new; behaviour matches Medium-Blog `scripts/research_data.py` at `df3517c`; no code copied (licence decision pending). The shared case code in the file (URLs for 13 paths, 6 selections, 18 sequences of answers, 9 materialisations of workspaces and caches in different states, against the registry, the cache only and the mirror) was run against Medium-Blog's module on Python 3.11, 3.12, 3.13 and 3.14, which agreed, and its results are frozen: the URL of each file, the locations kept, the requests, waits and results of each read, the report counts, `registry_downloads` and the files requested from the registry. Medium-Blog's test at line 45 checks the transport's request URL and one download through its cache; the cache half belongs to A1 and A5 |
| `tests/test_lab_compatibility_registry.py` | - | new: the shared case code in the file (73 URLs as the file of a canonical contract read by `read_raw_contract`, 49 paths given to `_relative`) was run against the lab at the source commit on Python 3.11, 3.12, 3.13 and 3.14, which agreed, and its results are frozen. Every path is judged as the lab judges it; every URL the lab refuses is refused, every URL both accept gives the same repository path, and the URLs only the lab accepts are listed with the reason |
| `tests/support/__init__.py`, `tests/support/network_guard.py` | - | new: `network_guard(allowed_hosts)`, a context manager, and the `no_network` fixture: name resolution and `connect`, `connect_ex` and `sendto` on any socket are refused with `NetworkBlocked` (not an `OSError`) unless the host name is allowed or an allowed name resolved to the address |
| `tests/test_network_guard.py` | - | new: blocked resolution, connections and datagrams, urllib and `http.client` blocked loudly, the fixture, allowed addresses and names reaching a loopback listener (and an allowed name's address only once it was resolved), restoration after an error, nesting and the allow-list's form |

## A3: contracts

Copied code. The four files below were copied from lab commit `3c77d31` ("Merge pull request
#183 from DiogoRibeiro7:refactor/connectors-reexports"); `git diff --stat d8ad4d5 3c77d31` over
them, and over the lab tests ported here, is empty, so they are also the source commit's. The
modules they import moved to the lakehouse, which this pull request adds as a dependency:
`data-platform-lakehouse` at commit `b2eb75aea6f9e608ccf47caceb38fbce2d0ae54c` of its `main`
branch (L0, L1, L2 and L6 merged), whose `raw.mirror` and `archive.catalogue` are copies of the
lab's `research/raw.py` and `research/catalog.py` at the source commit.

Import mapping:

| Lab module | Here |
|---|---|
| `data_platform_lab.research.catalog` | `data_platform_lakehouse.archive.catalogue` |
| `data_platform_lab.research.raw` | `data_platform_lakehouse.raw.mirror` |
| `data_platform_lab.research.raw_cli` (tests only) | `data_platform_lakehouse.raw.cli` |
| `data_platform_lab.research.contracts` | `data_platform_access.contracts.article` |
| `data_platform_lab.research.raw_contracts` | `data_platform_access.contracts.raw` |

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `src/data_platform_access/contracts/article.py` | `python/src/data_platform_lab/research/contracts.py` | copied: line 10 imports from `data_platform_lakehouse.archive.catalogue` instead of `data_platform_lab.research.catalog`; the other 96 lines are unchanged |
| `src/data_platform_access/contracts/raw.py` | `python/src/data_platform_lab/research/raw_contracts.py` | copied: line 14 imports from `data_platform_lakehouse.raw.mirror` instead of `data_platform_lab.research.raw`, and line 1, the module docstring, says "Resolve existing canonical source contracts of consumers through the raw mirror." instead of naming the Medium-Blog repository. The other 251 lines are unchanged, among them the public registry's name (line 16), the URL check (lines 115-125), every error message (which say "consumer contract", a generic term) and the report keys and their order (lines 229-253), including `r2_downloads`, counted from the `r2` transport the lakehouse's resolver reports for its mirror |
| `src/data_platform_access/contracts/schemas/article-data-v1.schema.json` | `schemas/article-data-v1.schema.json` | copied unchanged (Git blob `8aa2fdc7`, the lab's); package data, in the wheel and the sdist. Nothing in the package loads it: the code checks documents itself, as the lab's does |
| `docs/examples/article-data.example.json` | `docs/examples/article-data.example.json` | copied unchanged (Git blob `306a04e9`, the lab's) |
| `pyproject.toml` | - | A3 lines: `data-platform-lakehouse` by Git `rev` (the full commit SHA above, no extras), where the scaffold's comment said it would arrive; `jsonschema` (`>=4.18`) and `types-jsonschema` as development dependencies, for the schema tests only (the lab declares neither) |
| `poetry.lock` | - | relocked: adds `data-platform-lakehouse` 0.1.0 at `b2eb75a`, `jsonschema` 4.26.0, `jsonschema-specifications`, `referencing`, `rpds-py`, `attrs` and `types-jsonschema`; no locked version changed |

Stays in the lab:

- `python/src/data_platform_lab/research/contracts_cli.py` and `research/raw_contracts_cli.py`:
  the glue that registers these contracts with the lab's `research-data resolve` and `raw-data
  --contract` commands. Access has no command line; the client (A4) and the raw facade (A5) are
  its entry points. The lakehouse's raw-data command takes a resolver through
  `raw.extensions.register_contract_resolver`, and the tests register the lab's.
- `docs/research-data-reuse.md`, which documents the contracts through the lab's commands and
  deployment; the README's A3 section documents the modules.
- The article part of `python/tests/test_generic_archive.py`
  (`test_publish_and_resolve_generic_with_existing_catalogue`, lines 134-155: an article
  contract pinning a v2 generic table, resolved offline). It needs the v2 manifest parser, which
  arrives with the lakehouse's generic archive (L4); it is left for A4.

Tests:

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `tests/test_contracts_raw.py` | `python/tests/test_raw_contracts.py` | adapted. The lab's tests (lines 1-224) are unchanged except: the import lines (16-18) name `data_platform_lakehouse.raw.mirror`, `data_platform_lakehouse.raw.cli` and `data_platform_access.contracts.raw`; the `from_boto3` patch target (lines 177 and 206) is `data_platform_lakehouse.raw.cli.S3BlobStore.from_boto3`; and the two command tests (lines 168-224) run with a `registered` fixture, which gives the lakehouse's raw-data command an empty extension point and registers `_resolve_contract_files`, what the lab's `raw_contracts_cli.resolve_contract_files` (lines 12-17) does. An autouse fixture blocks sockets. New, after them: an offline miss is an error with nothing written; a mirror that fails, serves other bytes or announces another length stops the batch after one request, with nothing published; a corrupt cache entry fails closed and stays; an existing destination of the right size but other bytes fails before any request; copies are independent files with no temporary file left, and are reused when present; a contract over 4 MiB is refused unparsed (and one of exactly 4 MiB read); an announced length is refused before the body is read; refused URLs carrying a token are never repeated in the error; commits and file digests must be full lowercase SHAs; `contract_sha256` is the SHA-256 of the exact bytes |
| `tests/test_contracts_article.py` | `python/tests/test_research_catalog.py` (lines 82-113) | adapted. `test_article_contract_selects_exact_artifact_and_alias` publishes the fixture below instead of running the lab's ONS ingestion, curation and `from_ons` (`_archive`, lines 32-44, domain code that stays in the lab), as the lakehouse's `test_archive_catalogue.py` does; its resolution through the lab's research-data command (lines 103-105, which needs `research.cli`, arriving with L4) is replaced by the same offline resolution through a `DataCatalog` without a store, under a patch of `data_platform_lakehouse.archive.catalogue._read` that fails any archive read; `document` is annotated `dict[str, Any]` for mypy. New: the example read with the lakehouse's v1 models; offline resolution from the cache alone and its misses; full SHA-256 pins; a Parquet pin of another table refused with nothing cached; a corrupt cached table failing closed and staying; a tampered archive table never cached; cached tables linked into place with no temporary file left; the 1 MiB read budget; fixed error messages. Sockets are blocked |
| `tests/test_contracts_schema.py` | - | new: the schema is package data; the schema and the example are the lab's (SHA-256 after a Windows checkout's CRLF is turned back to LF); the schema is a valid Draft 2020-12 schema; the example is valid against it; on 23 changes of the example the schema and `read_contract` agree, and on 4 only the code refuses (`schema_version` 1.0, a duplicate alias, a column or table outside the v1 models) |
| `tests/test_lab_compatibility_contracts.py` | - | new: byte-equality with the lab. The scenario code in the file (between its `shared cases` markers) was run against the lab's `research/contracts.py`, `research/raw_contracts.py`, `research/catalog.py`, `research/raw.py` and `storage.LocalBlobStore` at the source commit (a `git archive` export of `python/src`, with DataExcept 1.2.0, core v0.2.0 and connectors v0.1.0) on Python 3.11, 3.12, 3.13 and 3.14, which agreed, and its result is frozen: `contract_sha256` and every parsed field of four raw contracts (one with a byte-order mark, one selecting another's file again) and 44 more documents (43 refused, one accepted); the `resolve_raw_contracts` report of a batch through a recording mirror, of its replay and of the batch from the cache alone, and 16 refused batches, each with the mirror's requests and the workspace and cache it left; `read_contract` of four article contracts and 35 refused ones; `resolve_contract` through the archive and offline, with each cached path made relative to the cache root, and 6 refused resolutions; compared case by case and as a whole, with key order. Also: `contracts.raw` judges each of A2's 73 URL cases exactly as the lab did (A2's frozen verdicts), and the URLs it accepts that `RegistryLocation` refuses are exactly A2's `STRICTER` list, plus three more of the same kinds |
| `tests/golden/lab-contracts-d8ad4d5.json` | - | generated: the scenario's result from the lab's code, as above, as indented JSON with its key order; every input is an example (an example registry commit, example bytes) or the fixture below |
| `tests/fixtures/archive_v1/` | written by `python/src/data_platform_lab/research/catalog.py` | copied byte for byte from `data-platform-lakehouse` at `b2eb75a` (`tests/fixtures/archive_v1/`, Git blobs `b6e4a661`, `16f199a5`, `99a8cbce`, `44c750f6` and `.gitattributes` `b111add5`, identical here): one v1 catalogue, `catalog/v1/bd9f502d....json`, and its three Parquet tables, which the lab's own code produced at the source commit from the synthetic ONS fixture of its tests (see that repository's PROVENANCE.md, L2). `.gitattributes` there keeps the bytes unconverted. Nothing comes from a deployed archive or a private bucket |
| `tests/test_package.py` | - | A3 lines: the lakehouse requirement is the full commit SHA with no extras; the lock and the installed distribution hold that commit; the core and connectors requirements are the lakehouse's own |
| `tests/test_dependency_boundary.py` | - | A3 line: the comment on `data_platform_lakehouse` in `ALLOWED`, already allowed by the scaffold, now records the dependency |
| `.github/workflows/ci.yml` | - | A3 section of the import check: from the installed wheel, the lakehouse is installed, the schema is package data, and an article contract and a raw-file contract are read offline |

## A4: client

New code. `DataClient` gives the lab's `research-data` command (`list`, `search` and `load`)
and its article contracts a library API over A1's cache, the lakehouse's archive catalogue and
A3's `contracts.article`. No lab code is copied into the package. The lab's command
(`research/cli.py`: `_store`, lines 119-150, and `main`, lines 214-251) and its `DataCatalog`
(`research/catalog.py`, lines 490-586, now the lakehouse's `archive.catalogue`) were read at
the source commit. The lakehouse dependency moves from `b2eb75a` to commit
`73645f40c92f6ac052813acc1686a0168b28322c` of its `main` branch (L4 merged: `archive.generic`
and the v2 manifest parser), whose `archive.catalogue` is still the lab's `research/catalog.py`.

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `src/data_platform_access/client.py` | `python/src/data_platform_lab/research/cli.py` (`_store`, lines 119-150; `main`, lines 214-251) | new, with the command's behaviour: the archive is a local directory that must exist (never created) or R2 through connectors' `resolve_object_store` with the `curated-read` role; discovery and matching are the lakehouse's `DataCatalog.list` and `search`, over the cache. Differs: the command builds `DataCatalog(cache_root, store=archive)`, which parses a catalogue before it caches it; here the client lists `catalog/v1/` and `catalog/v2/` itself (the same key pattern, size and `MAX_CATALOGUES` checks), verifies each catalogue into A1's cache, which caches it once its SHA-256 is verified, and gives `DataCatalog` the cache alone, so nothing of the lakehouse's opens the archive. `load` returns the table (Arrow or another output) rather than its `describe()` record; the record is `describe`. A version is the catalogue's SHA-256, from which the Parquet pin is taken; the command takes both. The command allows legacy credentials and locations; the client never does. The command's errors are one fixed line; here they are A1's, with the cause kept and only its type and setting names shown. New: the policies, the least-privilege record and refusal, size checks before any fetch (the command reads within the pinned size, after the request), the bytes hashed again as they are read for a result, `versions`, `stream`, `RetrievalMetadata` on every result |
| `src/data_platform_access/outputs.py` | - | new: the output names and filter triples of the plan's API sketch; argument checks, filters compiled to `pyarrow.compute` expressions, projection and the conversions to batches, records, pandas and polars (imported only for their output, with a `DependencyError` naming the extra) |

Tests:

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `tests/test_client.py` | - | new; sockets blocked. One section per rule: the policies and the one location (`offline` constructs nothing; `canonical` opens the archive only on a miss, once per call; other policies refused even when cached), versions (full SHA-256 only, never substituted; another catalogue's SHA-256 is one read, then a failure), no switch after a failure (a missing object, a missing archive directory), every read verified (tampered archive bytes never cached; bytes changed in the cache after their verification never returned), a corrupt catalogue or table failing closed until `invalidate`, atomic writes, limits and budget before any fetch; then R2 through `S3BlobStore` and an in-memory client (bounded GETs under the curated prefix, the least-privilege record and refusal from the constructor and the environment, an unusable role naming settings and never values, sanitised service errors, another length refused before the body is read, tampered bytes, listings), `ArchiveLocation`, `from_env`, the constructor, outputs through the client, discovery and the raw facade |
| `tests/test_outputs.py` | - | new: the argument checks, every operator, `in`, projection with filters on unprojected columns, null semantics, values the column cannot hold, every scalar kind, every conversion, a missing pandas or polars extra (made missing in `sys.modules`), and streaming |
| `tests/test_contracts_article_generic.py` | `python/tests/test_generic_archive.py` (`test_publish_and_resolve_generic_with_existing_catalogue`, lines 125-157) | adapted, the article part A3 left for A4: the lab's lines 125-133 (the table found by `search` and loaded into the reader's cache) and 134-157 (an article contract pinning the generic `example.observations` table, resolved by `resolve_contract` over a `DataCatalog` without a store, and a pin selecting a missing column refused). The archive is `tests/support/curated_archive.py`'s, without the lab's legacy v1 fixture beside it, so `len(catalog.list()) == 4` and the publication checks (lines 113-124, 126, 129 and 130, the lakehouse's own tests) are not repeated; the offline resolution runs under a patch of `data_platform_lakehouse.archive.catalogue._read` that fails any archive read; the corrupt-cache lines (158-160) are A1's and `tests/test_client.py`'s. New: `DataClient.resolve_contract` (the lab's report over the verified cache, one metadata record per dependency, offline afterwards with no store; `NotInCache`; a pin that disagrees with its catalogue, an unknown column, the budget and the limit, each failing after the catalogue read alone; invalid and unreadable contracts failing before any read) |
| `tests/acceptance/test_scenario_a.py` | - | new: Scenario A of the plan, steps 1-7, and the same retrieval over R2 (see README.md, A4) |
| `tests/golden/scenario-a-v1.json` | - | generated by the test's own `golden_records`: the `RetrievalMetadata` of steps 2-4 and of two R2 loads, with the catalogue and Parquet SHA-256s and sizes, which DuckDB produces, replaced by names. Kept with LF line endings by `tests/golden/.gitattributes` |
| `tests/support/curated_archive.py` | - | new: `build_archive`, a synthetic generic Silver archive built by the lakehouse's own code (`raw.inventory.read_inventory`, `curation.generic.read_plan` and `curate`, `archive.generic.from_generic`, `archive.catalogue.publish_catalogue` into a `LocalBlobStore`), as the lakehouse's tests build theirs; example raw files at an example registry commit, an example source and `CC BY 4.0`; `record_archive`, which records the client's local stores, reads and listings; `record_r2` and `CuratedClient`, an in-memory S3 client behind the real `S3BlobStore` (GETs and listings recorded, errors, lengths and bytes injectable). Example settings only: the bucket `example-bucket`, an endpoint of zeros, keys of repeated digits |
| `pyproject.toml` | - | A4 lines: the lakehouse `rev` above; `duckdb` (`>=2.0.1,<3.0`, the lab's constraint) as a development dependency, for the tests that build an archive; a mypy override for `pyarrow`, which ships no type information |
| `poetry.lock` | - | relocked from the base lock with `poetry lock`: the lakehouse's reference moves to `73645f4`, and `duckdb` 2.0.1 (development group) is added; no other locked version changed |
| `tests/test_package.py` | - | A4 line: `LAKEHOUSE_COMMIT` is the new pin |
| `tests/test_dependency_boundary.py` | - | A4 lines: comments on the pandas and polars entries of `OPTIONAL_IMPORTS`, now imported by `outputs`, and the decision that the package root does not re-export `DataClient` |
| `.github/workflows/ci.yml` | - | A4 section of the import check: from the installed wheel, the outputs with and without the extras, and an offline `DataClient` over an empty cache |

## A5: raw facade

New code. `RawFiles` gives the two uses of the lab's `raw-data` command (one pin by SHA-256, and a
batch of raw contracts into a workspace) a library API over A1's cache, A2's registry transport
and A3's `contracts.raw`. No lab code is copied. The lab's `RawResolver` (`research/raw.py`,
lines 84-136) and its command (`research/raw_cli.py`, `main`, lines 42-89) were read at the source
commit: the facade's adapter has the resolver's shape (`cache_root`, and `resolve(pin)` giving a
`ResolvedRaw` with the transport `cache` or `r2`), so that the copied `resolve_raw_contracts` runs
unchanged and its report is the lab's. The mirror is opened by the lakehouse's
`raw.cli.open_registry_mirror`, identical to the lab's (`research/raw_cli.py`, lines 19-39).
Medium-Blog's materialisation is compared only through A2's frozen values, imported from A2's test
module; nothing of Medium-Blog's is copied or run here.

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `src/data_platform_access/raw.py` | `python/src/data_platform_lab/research/raw.py` (`RawResolver`, lines 84-136), `python/src/data_platform_lab/research/raw_cli.py` (`main`, lines 42-89) | new, with the lab's behaviour: the cache first, the transport built only on a miss and only when one is selected, a corrupt entry failing closed, the transports `cache` and `r2` in the report, no fallback. `RawFiles.resolve` does what `raw-data --sha256` does and `RawFiles.materialise` what `raw-data --contract` does, through `resolve_raw_contracts`. Differs: the lab's resolver calls its mirror factory on each miss (its command memoises the factory with `functools.cache`); here the transport is built at most once per call. The lab copies each file into the workspace as soon as it is resolved, so a failure leaves the files before it published; here every object of the batch is verified into the cache (existing entries first, then the misses, after their sizes are checked against the cache's per-object limit and total budget) before anything is copied. The public registry is a second transport (`RawTransportFactory.registry`, reported as `registry`), and every file's URL is checked again by `RegistryLocation.from_url`, which is stricter than the lab's check. The mirror is opened without legacy credentials (the lab's command allows them). The policies are A1's `offline` and `canonical`. Errors are A1's, with the cause kept and only its type named, where the lab's command prints one fixed line. Every result carries `RetrievalMetadata` |

Tests:

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `tests/test_raw.py` | - | new; sockets blocked. One section per rule: the policies and the explicit transport (no default transport; `offline` builds nothing; `canonical` builds the selected transport only on a miss, once per call; other policies refused), no version substitution, every URL checked again (A3's `EXTRA_STRICTER` URLs, of the kinds of A2's `STRICTER` list, under `canonical` and `offline`; a URL that disagrees with its contract; a contract changed while it is read), limits before any fetch, no switch after a failure (statuses, a connection reset, a missing mirror object, an unusable mirror configuration, the registry asked for a bare SHA-256), every byte verified (from the registry and the mirror, and existing workspace files), a corrupt cache entry failing closed and staying, atomic writes, the metadata, and errors (wrapped with their cause, `JSONDecodeError` and `UnicodeDecodeError` included, never repeating a token or a query string) |
| `tests/acceptance/__init__.py`, `tests/acceptance/test_scenario_j.py` | - | new: Scenario J of the extraction plan, against a synthetic project (two raw contracts at an example commit, sharing one file, with a non-ASCII name and an empty file) and an injected opener, with the network guard allowing nothing. (1) A first run from an empty cache reads every object once from the registry, and the report and `registry_downloads` agree; (2) a second run into a fresh workspace reads only the cache and builds no transport; (3) `offline` materialises the same files from the cache alone; (4) `offline` with an empty cache is `NotInCache`, with nothing built; (5) a tampered, longer, shorter or empty file, served first or later, fails the run with no further request, nothing published and its bytes never cached; (6) A2's `STRICTER` URLs are refused before any request, with the registry, the mirror and `offline`. Then A2's nine frozen Medium-Blog materialisations, imported from `tests/test_medium_blog_compatibility_registry.py`, not copied: `RawFiles.materialise` gives the same report counts, `registry_downloads` and registry requests with the registry, `offline` and the mirror |
| `tests/support/raw_transports.py` | - | new: test doubles for the transports: example mirror settings (computed fakes in the R2 shapes), an in-memory S3 client, and `record_builds`, which records every registry transport and mirror the facade builds |
| `tests/golden/scenario-j-v1.json` | - | new: the reports and metadata of Scenario J's steps 1 to 3, compared byte for byte; every input is an example |
| `README.md` | - | A5 lines: the raw facade's module subsection; outside it, the two sentences that said no module had arrived (the introduction's "This is the scaffold" and the modules' "Nothing has arrived yet") now say which have |
| `CHANGELOG.md` | - | A5 entries under `[Unreleased]` |
| `tests/test_dependency_boundary.py` | - | A5 line: the comment in `OPTIONAL_IMPORTS`; `raw` needs no extra |
| `.github/workflows/ci.yml` | - | A5 section of the import check: from the installed wheel, a raw-file contract materialised offline, a miss in an empty cache and then a cache hit with nothing downloaded |

## A6: partitions

New code. `Tables.partitions` gives the `load` operation of the lab's partitioned command a
library API over A1's cache, A4's client and the lakehouse's partitioned archive. No lab code is
copied into the package. The lab's command (`research/partitioned_cli.py`: `main`, lines
110-135) and its `PartitionCatalog` (`research/partitioned.py`, lines 478-566, with `_set_hash`,
lines 109-110, and `parse_partitioned`) were read at the source commit, and the lakehouse's
`archive.partitioned` at its tag `v0.1.0` (L5: the same code). The lakehouse dependency moves
from commit `73645f4` of its `main` branch to the tag `v0.1.0`, commit
`b7525fad71487fa66adbcddeb770595265974f38`, which requires the same core and connectors tags.

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `src/data_platform_access/client.py` | `python/src/data_platform_lab/research/partitioned_cli.py` (`main`, lines 110-135), `python/src/data_platform_lab/research/partitioned.py` (`PartitionCatalog`, lines 478-566) | A6 lines, new, with the command's behaviour: a read names the dataset, the catalogue and the partition set, all exact, and the partition values; only their shards are read; discovery is the lakehouse's `PartitionCatalog.list` and `search`, over the cache. Differs: the command builds `PartitionCatalog(cache_root, store=archive)`, which fetches with the lakehouse's own reads; here the client verifies the catalogue and each selected shard into A1's cache itself (one location, opened lazily, sizes and budget checked before the first shard), then runs `PartitionCatalog.load` over the cache with no store, which checks the pin and values again and re-verifies every shard, and returns the rows as one Arrow table rather than the selection report. The command allows legacy credentials and locations; the client never does. Its errors are one fixed line; here they are A1's. New: `Tables`, `DatasetVersion`'s partition fields and `from_partitioned`, catalogue v3 in discovery, `load`'s refusal of a partitioned version, `RetrievalMetadata` per shard. A4's `_check_budget` and `_metadata` become the module functions `_check_budget` (any batch of artifacts) and `_record` (any artifact), with A4's messages unchanged |
| `src/data_platform_access/outputs.py` | - | A6 lines, new: `read_shards`; `SelectionError`'s docstring names the `path` output of several shards |

Tests:

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `tests/test_partitions.py` | - | new; sockets blocked. One section per rule, on a v3 archive with one row per shard (two parts per year): the policies and the one location (`offline` constructs nothing, at the catalogue or at a shard; `canonical` opens the archive only on a miss, once per call; other and unknown policies refused), versions and partition sets (full SHA-256 only; another SHA-256 is one catalogue read; a catalogue the lakehouse cannot parse; an unknown partition set or value, or a catalogue without the table, failing with no shard fetched; `load`, `stream` and `describe` refusing a partitioned version), arguments before anything is read (`values`, the `path` output, a missing extra), no switch after a failure (a missing shard), every read verified (a tampered first or later shard, a tampered catalogue, shards changed after the cache's verification and after the lakehouse's), a corrupt catalogue or shard failing closed until `invalidate`, atomic writes, the limit and the budget before any shard; then R2 (one bounded GET per selected shard, least privilege, a sanitised service error), order and outputs, metadata, and discovery over an archive with a v2 and a v3 catalogue |
| `tests/acceptance/test_scenario_e.py` | - | new: Scenario E of the plan, steps 1-6, and the same read over R2 (see README.md, A6) |
| `tests/golden/scenario-e-v1.json` | - | generated by the test's own `golden_records`: the `RetrievalMetadata` of steps 2-4 and of an R2 read, with the catalogue and shard SHA-256s and sizes, which DuckDB produces, replaced by names (each size named after its shard, as two shards may have the same size). Kept with LF line endings by `tests/golden/.gitattributes` |
| `tests/support/curated_archive.py` | - | A6 lines: `build_partitioned` and `PublishedPartitions`, a synthetic partitioned archive built by the lakehouse's own code (`curation.generic.curate`, `archive.generic.prepare_generic_manifest`, `archive.partitioned.prepare_partitioned` and `publish_partitioned` into a `LocalBlobStore`), as its `tests/test_partitioned_archive.py` builds one: an example table of six rows, partitioned by `year` (2020, 2021, 2022), from one example raw file at the example registry commit |
| `tests/test_client.py` | - | A6 lines: the assertion that the client has no `tables` attribute becomes a test of `DataClient.tables`; the R2 listing and the discovery test list `catalog/v3/` as well |
| `tests/acceptance/test_scenario_a.py` | - | A6 lines: discovery lists `catalog/v3/` as well (step 2 and the R2 run) |
| `pyproject.toml` | - | A6 lines: `data-platform-lakehouse` by Git `tag = "v0.1.0"` instead of `rev`, and its comment |
| `poetry.lock` | - | relocked from the base lock with `poetry lock`: the lakehouse's reference becomes `v0.1.0`, resolved to `b7525fa`, and the content hash changes; no locked version changed |
| `tests/test_package.py` | - | A6 lines: the lakehouse requirement is the tag; the lock and the installed distribution hold the tag and its commit |
| `tests/test_dependency_boundary.py` | - | A6 lines: the comment in `OPTIONAL_IMPORTS` (no extra), and the lakehouse's comment in `ALLOWED` (pinned by tag) |
| `README.md` | - | A6 lines: the A6 subsection; outside it, the introduction's list of what has arrived, the lakehouse paragraph and the extras table (the tag), and two lines of A4's subsection (discovery's order includes v3; `tables` exists) |
| `CHANGELOG.md` | - | A6 entries under `[Unreleased]` |
| `.github/workflows/ci.yml` | - | A6 section of the import check: from the installed wheel, the tagged lakehouse's `archive.partitioned`, and an offline partitions read over an empty cache (`NotInCache`, the `path` output refused) |

## Pins: lakehouse 0.2.0 and connectors 0.2.0

No code changes. Access moves to `data-platform-lakehouse` `v0.2.0`, commit
`5acef0ce2e748388dfaba737f2c41bae3823c069`, which requires `data-platform-connectors` `v0.2.0`
(commit `7f643583bc46a3ddeacce846074cba651289b9aa`) and the same core tag, `v0.2.0`; two tags
of one package cannot be installed together, so the connectors pin moves with it. Lakehouse
0.2.0 adds `parquet.export` and `archive.source` (L7) and changes nothing access uses.

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `pyproject.toml` | - | the connectors and lakehouse tags, and their comments |
| `poetry.lock` | - | relocked with `poetry lock`: the connectors and lakehouse references and versions, and the content hash |
| `tests/test_package.py` | - | the connectors pin, and the lakehouse tag and the commit it names |
| `tests/test_dependency_boundary.py` | - | the lakehouse's comment in `ALLOWED` |
| `.github/workflows/ci.yml` | - | the A6 import check's installed lakehouse version |
| `README.md` | - | the lakehouse paragraph and the extras table |
| `CHANGELOG.md` | - | the entry under `[Unreleased]` |

## A7: placements, targets and router

New code. The lab has no placement catalogue, target resolution or router: it reads one archive,
as A4's client does. ADR 0005 (catalogue and registry authority) and ADR 0006 (retrieval
policies and cache) were read at the source commit (unchanged since); the lakehouse's `archive.catalogue` (`TableEntry`, `parse_manifest`,
`canonical`, the `catalog/v1` and `catalog/v2` namespaces and `MAX_MANIFEST`) at its tag
`v0.2.0`; connectors' `providers.registry`, `object_storage.roles`, `object_storage.local` and
`object_storage.s3` at `v0.2.0`; and core's `config.providers` (the threshold policy `gate`) and
`config.extensions` at `v0.2.0`. Nothing is copied. A placement catalogue is not registered with
the lakehouse's `register_manifest_parser`: it has its own namespace (`catalog/v4`), names its
base and copies none of its entries, so every v1 and v2 read is unchanged.

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `src/data_platform_access/placements.py` | - | new: catalogue manifest schema version 4, its pure encoder, and its parser and binding to a v1 or v2 base, with every refusal |
| `src/data_platform_access/targets.py` | - | new: provider IDs resolved from local settings when a location is read; the readers' extension point and the object-storage reader (connectors' `resolve_object_store` with `curated-read`, without legacy credentials or locations, or a local directory) |
| `src/data_platform_access/router.py` | - | new: the policies `offline`, `canonical`, `preferred` and `remote` over a table's locations, with the reader, provider-registry, health and quota gates (connectors' `assess`, core's `gate`) |
| `src/data_platform_access/client.py` | - | A7 lines, new: the `router` argument and property, `from_env`'s router (`DATA_PLATFORM_TARGETS`), the recognition of a placement version (`_call`: the cache, then one archive read under `canonical`, `preferred` and `remote` for a client with a router, whose store a v1 or v2 read then reuses), routed sessions, the placement read (`_base`, `_placement`, `_artifact_reader`, `_placed`), `load`'s and `stream`'s `provider` argument (`_check_provider`), and `_entry`'s refusal of a cached placement catalogue. Every v1, v2 and v3 path is A4's and A6's, unchanged |
| `src/data_platform_access/cache.py` | - | A7 lines: `EntryKind.CATALOGUE_V4` (`catalog/v4/<sha256>.json` in the curated area), `Cache.resolve_routed` for the router's policies; `resolve`'s body moves unchanged into `_resolve`, which both call |
| `src/data_platform_access/policy.py` | - | A7 lines: `ROUTED_POLICIES`, `require_routed`, and a paragraph of the module docstring. `SUPPORTED_POLICIES` and `require_supported` are unchanged |
| `src/data_platform_access/errors.py` | - | A7 lines: `QuotaRefused`, a `PolicyRefused` |

Tests:

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `tests/test_placements.py` | - | new: the encoder's determinism and round trip, each refusal of the parser (identity, bytes, size, hash, canonical form, every key, schema version, base namespace and identity, tables, locations, receipts, roles, the canonical location, order, and values shaped like URLs, hosts, buckets, paths, e-mail addresses, account, project and key identifiers as provider, engine or format, none shown in the message), and each refusal of the binding (a table hash that disagrees with the base, another base's entries, tables missing on either side, the wrong namespace, a `content_sha256` receipt) |
| `tests/test_targets.py` | - | new; sockets blocked. Laziness (no setting read until a location is opened), the providers and settings, local targets (never created), S3 targets through connectors' `S3BlobStore` against an in-memory client (the role, a settings prefix, missing settings, least privilege), unusable kinds, roles and prefixes, the extension point; no message shows a setting's value |
| `tests/test_router.py` | - | new; sockets blocked. Every branch: requests, cache hits and `offline` consulting nothing, `canonical`, `remote`, `preferred`'s order (health, quota headroom, catalogue order), the reader, registry, health and quota gates (85%, 95%, unknown, unregistered, an essential read), refusals naming the policy and locations, and `read` moving on only under `preferred` |
| `tests/test_client_placements.py` | - | new; sockets blocked. v2 versions with and without a router (one probe, one store, the same records), `preferred` and `remote` still unsupported for them, the `provider` argument, `describe`'s refusal, metadata without targets, a client without a router, `offline`, unknown columns and tables, a corrupt cached table, a placement catalogue that does not verify or whose base is missing, least privilege, `from_env` |
| `tests/acceptance/test_scenario_g.py` | - | new: Scenario G of the plan (see README.md, A7) |
| `tests/acceptance/test_scenario_h.py` | - | new: Scenario H of the plan (see README.md, A7) |
| `tests/acceptance/test_scenario_i.py` | - | new: Scenario I of the plan (see README.md, A7) |
| `tests/support/placed_archive.py` | - | new: placement catalogues encoded by `placements.encode` over a base `build_archive` published, providers as local directories with byte-identical copies, their target settings, example providers, quotas and measurements in a provider registry of the test's own, and a recorder of the targets built and artifacts opened; every name is an example |
| `tests/test_cache.py` | - | A7 lines: the key and usage of `EntryKind.CATALOGUE_V4` in the two tests that list every kind |
| `tests/test_dependency_boundary.py` | - | A7 lines: the comment in `OPTIONAL_IMPORTS` (no extra) |
| `README.md` | - | A7 lines: the A7 subsection; outside it, the introduction's list of what has arrived |
| `CHANGELOG.md` | - | A7 entries under `[Unreleased]` |
| `.github/workflows/ci.yml` | - | A7 section of the import check: from the installed wheel, a placement catalogue encoded, read back and refused with a host as provider, the policies and reader installed, and an offline client with a target over an empty cache (`NotInCache`, `describe` refused, `hybrid` refused) |

## A11: project layout

New code. `ProjectLayout` and `RawFiles.materialise`'s `layout` argument place every file of a
batch in one research project's layout instead of at each contract's own `target`, so that a
project can read a shared contract whose target names the project that wrote it (Scenario J,
run J1, read one). The rule follows the behaviour that Medium-Blog's `project_contracts`
documents in its docstring and comments: each contract keeps its identity (dataset, pins,
registry paths), each destination becomes `<project>/data/<dataset>/<path below
datasets/<dataset>>`, or `<project>/data/<file name>` for a project with a flat layout, and a
local alias is refused, as it needs its own reviewed mapping. That function was read, not run,
and none of Medium-Blog's code, comments or docstrings is copied: its licence, the Apache
License 2.0, is not this repository's (see [A2](#a2-registry-transport)). The rule is
implemented here from that description. Medium-Blog's own lists of projects and of flat-layout
projects are not reproduced: the caller names the project and whether its layout is flat.

- Medium-Blog commit: `dc26725a5b1167b019651713995844d3d7c49916` (`main`, "Merge pull request
  #940 from DiogoRibeiro7/cleanup/remove-latex-build-intermediates", 2026-12-07), the commit
  Scenario J ran.
- Paths in the second column are Medium-Blog's (`MB:`).

| File here | Original path | Treatment |
|---|---|---|
| `src/data_platform_access/raw.py` | `MB:scripts/research_data.py` (`project_contracts`, lines 76-97) | A11 lines, new; behaviour matches Medium-Blog's `project_contracts` at `dc26725`; no code copied (another licence, see A2). `ProjectLayout`, `_PROJECT`, `_escapes`, `_rebase`, `materialise`'s `layout` argument, and a paragraph of the module's and of `materialise`'s docstrings. The same: identities kept, the two layouts, and a local alias (a destination that does not end with the file's registry path below its dataset) refused. Differs: the project and `flat` are arguments; a project that is not one path segment that POSIX and Windows both keep as given (the segment rules of `contracts.raw`'s `_relative`: no trailing `.` or space, no control character or `\:*?"<>|`, no Windows device name; and only ASCII letters, digits, `-`, `_` and `.`), a destination that would leave the workspace, and two files at one destination, compared without case, with different pins or spellings are refused before anything is requested or written, each naming the contract and the file by position (Medium-Blog leaves the last to `resolve_raw_contracts`, whose error names neither); the errors are A1's `ResolutionError`. The rebased contracts then run through `resolve_raw_contracts` and A5's adapter unchanged, so every A5 rule holds |
| `tests/test_raw.py` | - | A11 lines, new; sockets blocked. A layout moves every destination and nothing else (the report differs from the default run's only in `path` and `transport`, the same pins and datasets in the metadata, nothing downloaded twice); a flat layout; each refusal: a local alias (moved, renamed, another case, another folder), a destination that would leave the workspace (a parent, absolute, drive, climbing or backslashed project let through the project check) with nothing requested, cached or written in or beside the workspace, a project that is not one path segment that POSIX and Windows both keep as given (other characters, a trailing dot or space, a Windows device name with or without an extension; never repeated), the arguments' types, and two pins at one destination (in one contract, across two, without case, the same pin in another case, one dataset at two commits without `flat`); a verified workspace file reused and another failing closed; only verified files published |
| `tests/acceptance/test_scenario_j.py` | - | A11 lines: step 7 (a project's own contract and a shared one, whose target names another project, placed in the project's layout: destinations, pins, report counts, requests, and the run at the contracts' own targets from the same cache; the first project's contracts, which rename their files, refused) and step 8 (`offline` after a canonical run, from the workspace and from the cache, with and without a transport selected, nothing built). The `project` fixture's loop moves unchanged into `_project`, which step 7's fixture uses too. The golden file is unchanged |
| `README.md` | - | A11 lines, in the A5 subsection: the module row (`layout`, `ProjectLayout`), the "Project layout" paragraph and its example, and a sentence of the Scenario J paragraph |
| `CHANGELOG.md` | - | A11 entry under `[Unreleased]` |

## A7b: content hashes for serving copies

New code. The lab has no content receipt or serving read. The hash is not new: core's
`tables.canonical_sha256` (with `SourceTable`, `Row` and `PublicationError`) at its tag `v0.2.0`;
connectors' `parquet.read_parquet_rows` and the publication plans that compute the hash
(`relational/mysql/publication.py`, `document/publication.py`,
`analytical/motherduck/publication.py`, `google/publication.py`) at `v0.2.0`; and the lakehouse's
`archive.source.source_from_catalog` at `v0.2.0` were read, and are called (the plans and
`source_from_catalog` in tests only), never copied. ADR 0005 was read at the lab's commit
`35e0c37`.

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `src/data_platform_access/content.py` | - | new: `content_sha256_of`, `parquet_rows`, `content_sha256_of_parquet`, `ExpectedContent`, `verify_rows`, `ContentError` |
| `src/data_platform_access/serving.py` | - | new: `RowReader`, `ServingTable`, `check_limits`, `read_serving`, `batches`, the limits and the declared types' Arrow types; registers no reader |
| `src/data_platform_access/placements.py` | - | A7b lines: the table's `content_sha256` (encoded, parsed, in the canonical form and identity), the content receipt rules replacing A7's refusal in `bind`, and the module docstring |
| `src/data_platform_access/result.py` | - | A7b lines: `RetrievalMetadata.content_sha256`, the derived `schema_version` (2 with `content_sha256`, else 1), `SCHEMA_VERSION` 2 and `SCHEMA_VERSIONS`, and the module docstring |
| `src/data_platform_access/client.py` | - | A7b lines: `verify_placements`; `_catalogue` and `_read_placed`, which `_placement` and `_placed` now call; the serving read of rows (`_Rows`, `_PlacedRead`, `_read_rows`, and the router's attempt sending a content location there), with `load` and `stream` returning its verified rows; `_target_errors`, which `_artifact_reader`'s error handling moves into unchanged; `_check_budget`'s `fetches` argument; two paragraphs of the module docstring |
| `src/data_platform_access/targets.py` | - | A7b lines: the module docstring's paragraph on readers of rows |
| `tests/test_content.py` | - | new; sockets blocked. Agreement with connectors' MySQL, document, MotherDuck and BigQuery plans through their own code and with `source_from_catalog` over a published archive; Parquet that is not the declared table; every refusal of `verify_rows` (names, order, arity, row count, unhashable values, hash), none showing a value or host |
| `tests/test_serving.py` | - | new; sockets blocked. `read_serving` with an in-memory fake `RowReader`: matching rows (in any order), projections and filters after verification, one changed value, missing, reordered and extra columns, an extra row, declared types, malformed returns, reader errors without a host, the size and row limits and the policies before reading; under the router, `preferred` moving on after rows that do not verify, `remote` not, a limit stopping `preferred`, and the reader gate refusing a serving copy with no reader installed |
| `tests/test_client_serving.py` | - | new; sockets blocked. End to end through `load` and `stream` with a fake `RowReader` registered by `register_reader` in a registry of the test's own: `remote` verified and equal to the canonical read (version 2 metadata, nothing cached), columns and filters after verification with the reader asked for the whole table, `stream`'s batches, unknown columns, `preferred` moving on after a changed value or a reader error and `remote` not, a healthier copy that verifies, `canonical` and `offline` never building or calling the reader, a cached table, a reader that is not a `RowReader`, the limits before the target is opened, the path output, a provider without a target; no setting or host in errors |
| `tests/test_client_verify_placements.py` | - | new; sockets blocked. `verify_placements`: verified and unrecorded tables, the cache first and `offline`, the first mismatch failing with no later table read, no fallback to the serving copy after a failed, changed or refused canonical location, no other version, every other policy refused, the limit and budget before any read, `load` never verifying content, no target path or setting value in errors |
| `tests/test_placements.py` | - | A7b lines: the content hash in the encoder, the canonical form and the identity; each content receipt refusal when read and in code; A7's binding test of a content receipt replaced |
| `tests/test_result.py` | - | A7b lines: the version 2 golden and record, and its refusals |
| `tests/golden/retrieval-metadata-v2.json` | - | new: one version 2 record |
| `tests/support/placed_archive.py` | - | A7b lines: `rows_location`, `table_content` and `placed`'s `content` argument |
| `tests/test_dependency_boundary.py` | - | A7b lines: the comment in `OPTIONAL_IMPORTS` (no extra) |
| `README.md` | - | A7b lines: the A7b subsection; outside it, the introduction's list of what has arrived, A1's `result` row, and A7's JSON shape, serving copies paragraph and two of its guarantees |
| `CHANGELOG.md` | - | A7b entries under `[Unreleased]`, after A7's |
| `.github/workflows/ci.yml` | - | A7b section of the import check: from the installed wheel, the content hash of a small Parquet, `verify_rows` refusing a changed value without showing it, a placement catalogue with a content receipt read back, no reader of rows registered, metadata schema version 2; outside it, A1's `SCHEMA_VERSION` assertion (2) |

## A8: relational reads

New code. The lab has no reader of its serving copies: its MySQL publication writes and verifies
them, and nothing reads them back for research. Connectors' `relational/mysql/client.py`
(`MySQLClient`, its read-only statement guard, `pymysql_connector`, `quote_identifier`,
`sanitise`), `relational/mysql/publication.py` (`PublicationPlan`, `LEDGER`, `LedgerEntry`,
`MySQLVerifier`, `MySQLSink`, `verify`, `publish`), `relational/mysql/types.py` (`mysql_type`,
`family`), `relational/tidb/settings.py` (`resolve_tidb`, `TidbRole`, `CREDENTIALS`,
`TidbSettings`) and `relational/tidb/capabilities.py` and `identities.py` (the reader role's
`SELECT` grant) were read at its tag `v0.2.0`, and are called, never copied: the reader is the
read-only mirror of `verify` (the ledger entry, the type families, then `MySQLVerifier.read_rows`,
the publisher's own read-back), and `expected_families` computes what `PublicationPlan.
expected_families` does for the declared columns, which a test checks against connectors' own
plans. Core's `config.environment`, `config.errors` and `tables.canonical_value` were read at
`v0.2.0`. ADRs 0005, 0006 and 0007 were read at the lab's commit `35e0c37`.

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `src/data_platform_access/relational.py` | - | new: `Relational` (`select`), `MySQLTableReader`, `tidb_reader` and its registration for `mysql`/`table`, `read_table`, `accepted_entry`, `check_families`, `expected_families`, `ordered`, `driver_installed`, and the constants |
| `src/data_platform_access/client.py` | - | A8 lines: the import of `Relational`, the `_relational` attribute and the `relational` property. Nothing else changes: `select` reads through `load` |
| `pyproject.toml` | - | A8 lines: `pymysql` (optional, connectors' `mysql` extra's constraint) and the `mysql` extra |
| `poetry.lock` | - | A8 lines: `pymysql` 1.2.4, the version in the lab's and connectors' locks, the `mysql` extra and the content hash |

Tests:

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `tests/support/fake_mysql.py` | - | new: `FakeMySQL`, an in-memory MySQL-protocol database that answers exactly the statements connectors' client and publication issue, records every statement, transaction and connection, and enforces a write privilege; `install_pymysql`, a PyMySQL stand-in that connects to it; `publish_copy` and `publish_source` (connectors' own `publish`), `place_copies` and `target_settings`. Every host, user, database and password is an example |
| `tests/test_relational.py` | - | new; sockets blocked. Registration and no driver at import (in a subprocess); the extra; the target (`writer` and `admin` refused directly and through the client, other kinds and arguments, a reader user that is the writer's or the administrator's, PyMySQL missing, missing and invalid settings named without values, settings files never read, TLS verified for every host but a loopback one); the exact read-only statements and transactions; a read-only client whose own guard refuses a write; no pushdown of columns, filters or a limit; `select`'s order (whatever order the server returns rows in) and limit; a bad limit before anything is read; the ledger (another pin never used, another entry refused, content hash, base catalogue and row count, the row limit stopping `preferred`); type families, renamed and missing columns before any row is read; the physical table from the ledger, and an unsafe name never sent; one changed cell; server errors without host, user or password; `BOOLEAN`, `DATE`, `TIMESTAMP`, `DECIMAL` and null values hashing as published; `expected_families` against connectors' plans; `offline`, `canonical`, `preferred` and `remote` under the router; a v2 version read like `load` |
| `tests/acceptance/test_scenario_b.py` | - | new: Scenario B of the plan (see README.md, A8) |
| `tests/integration/__init__.py`, `tests/integration/conftest.py` | - | new: the integration tests' package, and the `mysql_service` marker |
| `tests/integration/test_mysql_service.py` | - | new; skipped unless `DATA_PLATFORM_ACCESS_MYSQL_SERVICE=1`. Both example tables published to a real MySQL server with connectors' writer path, the reader refused a write by the server, and each read under `remote` through `tidb:reader`, verified; the network guard allows the service's address only |
| `tests/test_dependency_boundary.py` | - | A8 lines: the comment in `OPTIONAL_IMPORTS` (no import of its own) |
| `tests/test_package.py` | - | A8 lines: the `pymysql` requirement and the `mysql` extra in the extras test |
| `README.md` | - | A8 lines: the A8 subsection; outside it, the `mysql` row of the extras table, the sentence after that table (the five extras), and the introduction's list of what has arrived (A8, and A9 and A10a, merged before it) |
| `CHANGELOG.md` | - | A8 entries under `[Unreleased]`, after A7b's |
| `.github/workflows/ci.yml` | - | A8 section of the import check: from the installed wheel without the extra, the reader registered, no driver imported or installed, the writer role refused, a reader target refused naming the `mysql` extra, and a bad limit refused before anything is read |
| `.github/workflows/relational-integration.yml` | - | new: the `mysql:8.4` service container job (a writer identity, a `SELECT`-only reader identity, TLS off for the loopback host through connectors' flags, throwaway passwords, no secret, `pull_request` and `push` only) that runs `tests/integration` |

## A9: document reads

New code. The lab reads no serving copy. What it reads is connectors' at its tag `v0.2.0`:
`document/publication.py` (`DocumentPlan`, `verify`, `publish`, `LEDGER`),
`document/mongodb/store.py` (`MongoDocumentStore`, `load_driver`) and
`document/mongodb/settings.py` (`resolve_mongodb`, `MongoSettings`), with core's
`documents/contracts.py` (`DocumentContract`) and `config/providers.py`
(`Capability.DOCUMENT_STORE`) at `v0.2.0` and the lakehouse's `archive.source.source_from_catalog`
at `v0.2.0`. These were read and are called (`publish`, `DocumentPlan` and `source_from_catalog`
in tests only), never copied: `read_documents` is the read-only mirror of `verify`'s gates.
Connectors' `tests/test_document_mongodb_atlas.py` at `v0.2.0` was read for the shape of its
fake PyMongo.

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `src/data_platform_access/documents.py` | - | new: `MongoRowReader`, `mongodb_reader` and its registration (`READER`), `read_documents` and `DocumentSource`, `document_contract`, `entry_contract`, `require_driver`, `Documents.find`, `DocumentPage`, and the page token |
| `src/data_platform_access/serving.py` | - | A9 lines: `ServingTable.keys`, filled by `ServingTable.of` (the base catalogue's identity is A10a's `ServingTable.catalog_sha256`) |
| `src/data_platform_access/client.py` | - | A9 lines: the `DataClient.documents` property (importing the module on first use) and its `TYPE_CHECKING` import |
| `pyproject.toml`, `poetry.lock` | - | A9 lines: the optional `pymongo` `>=4.10,<5.0` and the `mongodb` extra; the lock adds PyMongo and dnspython, both optional |
| `tests/test_documents.py` | - | new; sockets blocked. The registration; targets other than `mongodb:reader`, unusable and legacy settings, least privilege, PyMongo missing (in process and in a fresh interpreter), building a reader requesting nothing; a typed table through connectors' `publish` and `read_documents` with the exact operations; every ledger, validator, count and document refusal at the first difference, what a ledger need not record, the limits, a table without a document form; `find`'s arguments before any read, undeclared columns before the table is read, canonical, offline and serving documents equal, equality filters, tokens, least privilege, store errors, the extra, errors without settings |
| `tests/acceptance/test_scenario_c.py` | - | new; sockets blocked. Scenario C: connectors' `publish` into a recording server, a placement catalogue with a content receipt, pages, tokens and metadata under `remote` and `preferred` equal to the canonical read, the filter and projection never reaching the server, foreign tokens, and one changed document, another validator, an extra document and other ledger content refused |
| `tests/support/fake_mongo.py` | - | new, written here: the driver namespace and the classes' method signatures follow connectors' test fake; the recording of every operation, the validator enforcement and the naive UTC dates are new |
| `tests/support/document_archive.py` | - | new: publishing an example base with connectors' `publish` (`publish_documents`, `publish_with`), its placement catalogue and target settings; example values only |
| `tests/integration/__init__.py`, `tests/integration/conftest.py`, `tests/integration/test_mongodb_service.py` | - | new: the `mongodb_service` marker and the test CI's `mongodb` job runs against a `mongo:7` service container; skipped elsewhere |
| `tests/test_package.py` | - | A9 lines: the `pymongo` requirement and the `mongodb` extra in the extras test |
| `tests/test_dependency_boundary.py` | - | A9 lines: the comment in `OPTIONAL_IMPORTS` (no import of the extra) |
| `README.md` | - | A9 lines: the A9 subsection; outside it, the `mongodb` row of the extras table |
| `CHANGELOG.md` | - | A9 entries under `[Unreleased]`, after A7b's |
| `.github/workflows/ci.yml` | - | A9 lines: the import check's A9 section (no driver loaded, the reader registered, `DependencyError` naming the extra without PyMongo), and the `mongodb` job |

## A10a: analytical reads

New code. The lab has no reader of its MotherDuck copies by pin: its MotherDuck command line
looks a dataset's table up with `latest_accepted` (`motherduck/cli.py`), the newest accepted
one, which access never does.
Connectors' `analytical/engine.py` (`AnalyticalEngine`, `local_connector`, `motherduck_connector`,
`Policy`, `quote`, `sanitise`), `analytical/motherduck/publication.py` (`TablePlan`, `LEDGER`,
`ledger_ddl`, `ledger_rows`, `accepted`, `latest_accepted`, `reconcile`, `publish`,
`table_exists`, `_TYPES`), `analytical/motherduck/settings.py` (`resolve_motherduck`,
`resolve_target`, `MotherDuckSettings.uri` and `describe`), `analytical/motherduck/
capabilities.py` and `quota.py`, its provider profile of MotherDuck (`providers/documented.py`)
and its tests' in-process stand-in for MotherDuck (`tests/test_analytical_motherduck_
publication.py`) were read at `v0.2.0` (commit `7f643583bc46a3ddeacce846074cba651289b9aa`);
the engine, the connectors, `quote`, `LEDGER`, `_TYPES`, `table_exists` and
`resolve_motherduck` are called, and `TablePlan`, `publish` and `latest_accepted` are called in
tests only. Nothing is copied: the ledger lookup is a parameterised `SELECT` of the reader's own,
because connectors' exact lookup, `accepted`, returns no catalogue identity. The lakehouse's
`archive.source.source_from_catalog` (tests only) at `v0.2.0`, and ADRs 0005, 0006 and 0007 at
the lab's commit `35e0c37`, were read. DuckDB 2.0.1 (the locked version) runs the tests.

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `src/data_platform_access/analytical.py` | - | new: `READER` (registered on import), `analytical_reader`, `AnalyticalReader`, `declared_types` and the target kinds `duckdb:<path>` and `motherduck:reader`; the read path (the exact ledger entry, its checks, the columns and types, the limits, the count, the whole table) |
| `src/data_platform_access/serving.py` | - | A10a lines: `ServingTable.catalog_sha256` (default `None`) and `ServingTable.of` setting it from the base entry |
| `pyproject.toml` | - | A10a lines: the optional `duckdb` dependency (connectors' `duckdb` extra's constraint) and the `duckdb` extra |
| `poetry.lock` | - | relocked with `poetry lock`: `duckdb` 2.0.1 (already locked for the dev group) in the main group under the `duckdb` extra, the `[extras]` table and the content hash |

Tests:

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `tests/test_analytical.py` | - | new; sockets blocked. The registration and the extra; each target kind and every refusal of its setting (another MotherDuck argument, missing DuckDB, a missing, relative or non-file path, missing or invalid MotherDuck settings, least privilege), none showing a path, database or token; the exact ledger entry with two versions accepted in one file, never the newest; each refusal before any row is read (content hash, catalogue, unknown catalogue, row count, two entries, no ledger, no entry, an invalid or missing table, columns missing, extra, renamed or retyped, an unmapped declared type, the row and size limits, a table holding other rows); one changed cell verified by `read_serving`; the read-only, select-only session, its locked configuration, nothing written, the session closed after every read, failed or not; MotherDuck through a local stand-in for `md:` URIs (SaaS mode, the token only in `config`, through the client with metadata and least privilege, a failed connection naming only its type) |
| `tests/acceptance/test_scenario_d.py` | - | new: Scenario D of the plan (see README.md, A10a) |
| `tests/support/analytical_copy.py` | - | new: tables published by connectors' own `TablePlan.build` and `publish` into a local DuckDB file (both sessions cursors of one connection, as connectors' tests do with their in-memory stand-in), a writable connection for changes, and a recorder of every statement connectors' engine runs; every name is an example |
| `tests/test_package.py` | - | A10a line: the extras the distribution offers include `duckdb` |
| `tests/test_dependency_boundary.py` | - | A10a lines: the comment in `OPTIONAL_IMPORTS` (no import of its own) |
| `README.md` | - | A10a lines: the A10a subsection; outside it, the `duckdb` row of the extras table |
| `CHANGELOG.md` | - | A10a entries under `[Unreleased]`, after A7b's |
| `.github/workflows/ci.yml` | - | A10a section of the import check: from the installed wheel, the reader registered on import, a MotherDuck target other than the reader refused, and a duckdb target refused without DuckDB naming the extra (with DuckDB, opened read-only) |

## A10b: federated queries

New code. The lab has no federated query: ADR 0007
(`docs/architecture/adr/0007-federated-query-sandbox.md`, the same blob at the lab's commits
`d8ad4d5`, `3c77d31` and `35e0c37`) was read and is implemented here, phase 1 only. Connectors' `analytical/engine.py` at `v0.2.0` (`AnalyticalEngine`
with `read_only=True`, its `statement_types` and `register`, `Policy`, `quote`, `sanitise`) is
called, never copied; its `local_connector` is not used, because it leaves external access on and
sets no limits, so the module opens its own locked-down connection and hands it to the engine.
DuckDB's own parser decides what a statement is (`extract_statements`, through the engine, and
`json_serialize_sql`); nothing is matched with patterns.

**ADR 0007's assumption, verified.** A registered Arrow table stays queryable after
`enable_external_access=false` and `lock_configuration=true`: true on DuckDB 2.0.1 (the locked
version; pyarrow 26.0.1) on Windows, by
`tests/test_analytics.py::test_adr_0007_a_registered_arrow_table_stays_queryable_under_the_lock_down`,
which CI runs on Linux and Windows, and the CI import check repeats it from the installed wheel. Found with it, on 2.0.1: the lock-down refuses every file, URL, glob,
file `ATTACH`, `COPY`, `EXPORT`, `IMPORT`, extension `INSTALL` and `LOAD`, and `duckdb_extensions()`
with a `PermissionException`, and every `SET`, `RESET`, `PRAGMA` and profiling call with an
`InvalidInputException` (configuration locked); `ATTACH ':memory:'`, `CREATE`, `CHECKPOINT` and
`VACUUM` still run against the in-memory database, and `current_setting`, `duckdb_settings()`,
`pg_settings` and `SHOW` still expose `secret_directory`, `allowed_paths` (filled in by DuckDB)
and the time zone (not a startup option), so the statement check refuses all of them.

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `src/data_platform_access/analytics.py` | - | new: `Analytics.query`, `DatasetRef`, `QueryLimits`, `DEFAULT_LIMITS`, the lock-down (`LOCKED_DOWN`, the connector, the settings read back), the statement check (`QUERY_NODES`, `TABLE_FUNCTIONS`, `REFUSED_FUNCTIONS`, the catalogue's relation names), the input limits from the pins and on the tables read, the deduplicated reads through `load`, registration, timed and bounded execution, closing |
| `src/data_platform_access/errors.py` | - | A10b lines: `QueryRefused`, with `limit` |
| `src/data_platform_access/policy.py` | - | A10b lines: `local` in `SUPPORTED_POLICIES` and `ROUTED_POLICIES`, `CANONICAL_READS`, the docstrings |
| `src/data_platform_access/client.py` | - | A10b lines: `DataClient.analytics` (imports the module when called); `_Session` reads the archive under `CANONICAL_READS`; `_PROBED` gains `local`; the module, `POLICY_VARIABLE`, `_Session` and `load` docstrings |
| `src/data_platform_access/router.py`, `raw.py` | - | A10b lines: `local` routed and fetched as `canonical` (`CANONICAL_READS` in place of `is Policy.CANONICAL`), the docstrings |
| `src/data_platform_access/cache.py`, `serving.py` | - | A10b lines: docstrings, and `check_limits`' message naming `local` |
| `pyproject.toml` | - | A10b lines: comments only; the `duckdb` extra is A10a's |
| `poetry.lock` | - | unchanged (A10a's) |

Tests:

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `tests/test_analytics.py` | - | new; sockets blocked. ADR 0007's assumption; the connection opened locked down before any registration or statement (a recording stand-in for the `duckdb` module); the lock-down alone refusing files, URLs and extensions (a sentinel file's access time unchanged, nothing written) and any setting change; every refused statement before anything is read, registered or run, without the SQL, a path or a host in the message; every catalogue relation and every table function and table macro but the allowed ones; the limits and their checks before any fetch and on the tables read; the result limit (also when the reader's batches end on the limit), the time limit, memory and temporary disk (removed after); `hybrid` and unknown names; one read per dataset; the connection closed on every failure; records in alias order under `local`, `canonical` and `offline`; accepted query shapes; arguments; the missing extra; `QueryRefused` pickling |
| `tests/test_local_policy.py` | - | new; sockets blocked. Every read under `local` against the same read under `canonical` (`load`, `stream`, discovery, partitions, A8's `relational.select`, A9's `documents.find`, raw files, the router's route and refusal), and `hybrid` refused everywhere |
| `tests/acceptance/test_scenario_f.py` | - | new: Scenario F's offline part (see README.md, A10b), over `tests/fixtures/archive_v1` and A7b's fake `RowReader` (imported from `tests/test_client_serving.py`) |
| `tests/test_policy.py`, `test_cache.py`, `test_raw.py`, `test_client.py`, `test_partitions.py`, `test_router.py`, `test_serving.py` | - | A10b lines: `local` removed from the policies they expect refused (A1, A4, A5, A6, A7 and A7b tests), and asserted implemented where they list the implemented ones |
| `tests/test_dependency_boundary.py` | - | A10b lines: `analytics` may import `duckdb`; `EXTRAS` gains `duckdb` |
| `README.md` | - | A10b lines: the A10b subsection (federated queries, the lock-down, limits, `local`, what is refused, ADR 0007 status); outside it, the introduction's policies and list, the import-direction row, the `duckdb` extra's use, A1's `policy` row, A7's policy list and placement recognition, a verb tense in A10a's, and the development paragraph |
| `CHANGELOG.md` | - | A10b entries under `[Unreleased]`, after A10a's |
| `.github/workflows/ci.yml` | - | A10b section of the import check (no module loads DuckDB on import; with the extra, the lock-down refusing a file and reading a registered Arrow table, a refused `DROP` and an offline miss; without it, the extra named) and a wheel install with the `duckdb` extra; outside it, the extras map gains `duckdb`, and A1's and A7's assertions of the implemented and routed policies |

## A12: serving readers' consistency

New code. No file comes from another repository: the serving readers of A8, A9 and A10a are
aligned on what A8 and A10a already did for a missing driver and for no ledger entry of the pin,
on one refusal, before anything is read, of a table that names no base catalogue, and
`verify_placements` on A10b's `CANONICAL_READS`.

| File here | Original path at the source commit | Treatment |
|---|---|---|
| `src/data_platform_access/documents.py` | - | A12 lines: `require_driver` raises `TargetError` naming the extra (the `dataexcept` import goes); `_serving_contract` refuses a table that names no base catalogue as `VerificationFailed` before anything is read, and one without a key as `ResolutionError`, as before; `_accepted` raises `ResolutionError` for no ledger entry of the pin, naming no collection; the module, `read_documents`, `_accepted`, `require_driver`, `mongodb_reader` and `find` docstrings |
| `src/data_platform_access/relational.py` | - | A12 lines: `accepted_entry` refuses a table that names no base catalogue before the ledger lookup, then always compares the ledger's catalogue; the module, `accepted_entry` and `select` docstrings |
| `src/data_platform_access/analytical.py` | - | A12 lines: `_require_catalogue`, called by `read_rows` before any session is opened, refuses a table that names no base catalogue with A8's and A9's reason; the check leaves `_check_entry`; the module and `read_rows` docstrings |
| `tests/test_analytical.py` | - | A12 lines: the table without a base catalogue is refused with no connection and no statement (so no ledger query), and the same recording reader connects and asks the ledger when the table names its catalogue |
| `src/data_platform_access/client.py` | - | A12 lines: `_VERIFYING` takes `CANONICAL_READS`; `verify_placements` checks the budget under `CANONICAL_READS`, and its message and docstring name `local`. No router or other client change |
| `tests/test_relational.py` | - | A12 lines: the hand-built table without a catalogue is now refused, with no connection, transaction or statement recorded |
| `tests/test_documents.py` | - | A12 lines: PyMongo missing as a `TargetError` (in process, in a fresh interpreter, and through the client: `remote` names the extra, `preferred` reads the canonical Parquet); a table that names no base catalogue, with or without a key, `VerificationFailed` with nothing read (moved out of the `ResolutionError` cases); no ledger entry for the pin a `ResolutionError` after the one ledger call (moved out of the `VerificationFailed` cases), and through the client, as A8's test does: `remote` fails and `preferred` reads the canonical Parquet, the server asked only for the pin's entry each time |
| `tests/test_client_verify_placements.py` | - | A12 lines: `local` proves what `canonical` proves from the same archive objects and locations, with records naming `local`, and refuses a mismatch, the limit and the budget as `canonical` does; `local` leaves the refused policies |
| `README.md` | - | A12 lines: "What every serving reader does" in A7b's subsection; `local` in A7b's, A8's, A9's and A10b's text on the policies; A8's, A9's and A10a's text on a missing driver and a table without a base catalogue; A9's text on no ledger entry for the pin |
| `CHANGELOG.md` | - | A12 entry under `[Unreleased]`, after A10b's |
| `.github/workflows/ci.yml` | - | A12 lines in the import check's A9 section: `TargetError` in place of `DependencyError` |

## 0.3.1 The licence

Nothing was extracted. The code is that of `v0.3.0`: only the licence changed, to the PolyForm
Noncommercial License 1.0.0 (pull request #20), with the version and the pins, which move to
core `v0.2.1` (`11ea047d36dc5c1bc38b3950cd68f2c1568b94e3`), connectors `v0.2.1` (`ceb498c094f7d2774f17a18a996bdffe5f55c9ce`) and
lakehouse `v0.3.1` (`e439c525d1b8a321114a0c059e672a52075465ed`), their earlier code under the same licence.

| File here | Treatment |
|---|---|
| `pyproject.toml`, `poetry.lock`, `src/data_platform_access/__init__.py` | version 0.3.1; core and connectors `v0.2.1`, lakehouse `v0.3.1` |
| `tests/test_package.py`, `.github/workflows/ci.yml` | the pins and the lakehouse version they expect |
| `README.md`, `CHANGELOG.md`, `PROVENANCE.md` | the dependency table and note, the install examples, the 0.3.1 entry and this section |
