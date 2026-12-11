# data-platform-access

The data access SDK of the data platform, for research projects, dashboards and machine-learning
code: discover datasets, retrieve pinned versions verified against their SHA-256 identities, and
keep working offline from a verified local cache. Results are Apache Arrow tables, with pandas
and polars as optional extras. It reads what the lakehouse archived, through
[`data-platform-core`](https://github.com/DiogoRibeiro7/data-platform-core),
[`data-platform-connectors`](https://github.com/DiogoRibeiro7/data-platform-connectors) and
[`data-platform-lakehouse`](https://github.com/DiogoRibeiro7/data-platform-lakehouse); it never
acquires data from a provider, which is the pipelines' job.

There is no silent upstream fallback. Every call runs under one explicit retrieval policy that
names where it may read: `offline` reads the verified cache only and never builds a network
client, and `canonical` reads the cache, then exactly one location: the accepted canonical
archive, or for raw files the transport the caller selected. `local` reads exactly as
`canonical`, and runs a federated query in a locked-down local DuckDB. `preferred` and `remote`
read the cache, then the locations a pinned placement catalogue lists, serving copies included,
each verified: `remote` only the one the call names, and `preferred` another listed location
only after a failure. No policy contacts an original source provider. Two things are not
implemented: the `hybrid` policy, which is `PolicyNotSupported` and never replaced by another
policy, and pushdown (ADR 0007's phase 2): filters, projections and federated queries run here,
after verification, and nothing is sent to a remote engine. There is no silent
version substitution either: a version is a full SHA-256 identity, never "latest", a pin that
disagrees with its catalogue fails, and another version is never tried. Offline reads come from
a verified cache: entries are content-addressed, re-hashed when read and written atomically, and
a corrupt entry fails the read instead of being fetched again.

Parts of the code are extracted from
[`data-platform-lab`](https://github.com/DiogoRibeiro7/data-platform-lab) without its Git history,
one pull request per area ([below](#modules)); [PROVENANCE.md](PROVENANCE.md) lists the source
commit, the original path of every file and what changed. Version 0.1.0 holds the cache, the
policies, results and errors (A1), the registry transport (A2), the contracts (A3), the client
(A4), the raw-file facade (A5) and partitioned tables (A6). Version 0.2.0 adds placements,
targets and the router (A7), content hashes for serving copies (A7b), verified reads of serving
copies in TiDB and MySQL (A8), in MongoDB (A9) and in DuckDB and MotherDuck (A10a), federated
queries with the `local` policy (A10b), a project layout for `materialise` (A11) and one rule
for the serving readers' edge cases (A12).
Its design and the migration it
belongs to are described in the
[data-platform-lab architecture records](https://github.com/DiogoRibeiro7/data-platform-lab/tree/main/docs/architecture),
the retrieval policies and the cache in
[ADR 0006](https://github.com/DiogoRibeiro7/data-platform-lab/blob/main/docs/architecture/adr/0006-retrieval-policies-and-cache.md).

## Import direction

| Package | May import |
|---|---|
| `data-platform-core` | the Python standard library only |
| `data-platform-connectors` | core and DataExcept; each driver only in its own modules, as an optional extra |
| `data-platform-lakehouse` | core, connectors |
| `data-platform-access` (this) | core, connectors, lakehouse, DataExcept and pyarrow; pandas, polars and DuckDB only in their own modules, as optional extras |
| `data-platform-pipelines` | core, connectors, lakehouse, access |

Access never imports `data_platform_pipelines`, the private deployment repository
(`data_platform`), the public registry's own code (`data_registry`) or the lab, and reaches
boto3 only through connectors. Network clients, from the standard library (`urllib.request`,
`http.client`) or not (`requests`, `httpx`, `urllib3`, `aiohttp`), are allowed only in
`data_platform_access.transports`, so no other module can reach a provider or an upstream
source. Package `__init__` modules import nothing, and every import is absolute.
[`tests/test_dependency_boundary.py`](tests/test_dependency_boundary.py) parses every module and
fails on any import outside these rules, including imports inside functions, under
`TYPE_CHECKING` and through `importlib`. The package holds no deployment data: no account,
project, bucket or host names.

The lakehouse is a dependency since A3, pinned by its Git tag since A6. Version 0.3.0 of access
pins lakehouse `v0.3.0` to read catalogues containing `xlsx-flat` tables, without any of its extras; version 0.3.1 pins `v0.3.1`, the same code under the PolyForm Noncommercial License; version 0.4.0 pins `v0.4.0`, to read catalogues containing the Weekly Oil Bulletin and AMECO tables; version 0.5.0 pins `v0.5.0`, which adds the recipe's `omit_rows_without` without changing what readers check, so it installs beside pipelines 0.6.0. That tag requires the same core and connectors tags
as this package, which
[`tests/test_package.py`](tests/test_package.py) checks.

## Extras

| Extra | Installs | Used for |
|---|---|---|
| (none) | `data-platform-core` v0.2.1, `data-platform-connectors` v0.2.1 with its `s3` extra (boto3), `data-platform-lakehouse` v0.5.0 (no extra), `DataExcept` 1.2.0, `pyarrow` >=17.0.0 (locked at 26.0.1) | every module imports; results as Arrow tables, record batches, Python records or files |
| `pandas` | `pandas` >=2.2,<4.0 | results as pandas DataFrames |
| `polars` | `polars` >=1.0,<3.0 | results as polars DataFrames |
| `mysql` | `pymysql` >=1.1,<2.0 (locked at 1.2.4), the driver of connectors' `mysql` extra | reading serving copies in TiDB or MySQL (A8, `relational`) |
| `duckdb` | `duckdb` >=2.0.1,<3.0 (what connectors' `duckdb` extra installs) | reading analytical serving copies, in a local DuckDB file or MotherDuck (A10a); federated queries in a locked-down local DuckDB (A10b) |
| `mongodb` | `pymongo` >=4.10,<5.0 (connectors' constraint for its `mongodb` extra) | reading MongoDB serving copies (A9) |

There are five extras. `pandas` and `polars`, declared with the first modules, return results
as data frames. `mysql` (A8), `mongodb` (A9) and `duckdb` (A10a) install the drivers of serving
copies, with the constraints of connectors' extras of the same names; access never imports a
driver itself to read a copy, as connectors import it when a reader first opens a copy. The
`duckdb` extra also runs federated queries (A10b): `analytics` is the one module that imports
DuckDB itself, when a query runs. Each module's extra is listed with its module.

## Modules

Each area arrived in its own pull request, which filled in its own subsection here. Every
subsection below is released: A1 to A6 in 0.1.0, A7 to A10b in 0.2.0.

### A1: cache, policy, result and errors

The retrieval policies, the verified cache, the metadata every result carries, and the errors.
There is no network code here: a cache miss is read through a `Fetcher` the caller supplies,
which the client and the raw facade build.

| Module | Contents | Extra |
|---|---|---|
| `data_platform_access.policy` | `Policy`, with the six names of ADR 0006 (`offline`, `canonical`, `local`, `preferred`, `remote`, `hybrid`); `parse_policy` accepts the exact names only, and `require_supported` passes `offline` and `canonical` (and `local`, since A10b) and refuses the others with `PolicyNotSupported`, never lowering them to another policy | none |
| `data_platform_access.cache` | `CacheConfig` (the two directories, the limits, `from_env`) and `Cache`: `lookup` and `store` (the primitives), `resolve` (the cache, then one `Fetcher` under the policy), `usage`, `verify`, `invalidate` and `stats` (hits, misses, bytes fetched) | none |
| `data_platform_access.result` | `Retrieved[T]` and `RetrievalMetadata` (schema version 1; version 2, from A7b, for rows verified by their content hash): the resolved version, provider, role, transport and policy of every result, whether it came from the cache, and that it was verified; `describe()` gives JSON, frozen in `tests/golden/retrieval-metadata-v1.json` and `retrieval-metadata-v2.json` | none |
| `data_platform_access.errors` | `AccessError` (a `ValueError`) and `NotInCache`, `VerificationFailed`, `PolicyRefused`, `PolicyNotSupported` (a `PolicyRefused`) and `ResolutionError`: each names the policy and the locations tried, keeps the lower layer's error as `__cause__`, and has a sanitised message | none |

**Where the cache lives.** `DATA_PLATFORM_CACHE_DIR` holds `raw/` and `curated/`, and
`DATA_PLATFORM_RAW_CACHE` and `DATA_PLATFORM_CURATED_CACHE` override each one. Without them the
cache is `data-platform/` in the user cache directory (`%LOCALAPPDATA%` on Windows,
`~/Library/Caches` on macOS, `$XDG_CACHE_HOME` or `~/.cache` elsewhere). Empty values count as
unset.

**The lab's caches are reused as they are.** The key layouts are the lab's: raw objects at
`sha256/<sha256>`, as `research/raw.py` writes them, and curated files at
`catalog/v1/<sha256>.json`, `catalog/v2/<sha256>.json`, `catalog/v3/<sha256>.json` and
`parquet/v1/<sha256>.parquet`, as `research/catalog.py` and `research/partitioned.py` write
them. Temporary files have the lab's names (`tmp*` for raw objects, `.research-*` for curated
files) in the entry's own directory, and are reported, never read. To use what the lab has
already downloaded:

```sh
export DATA_PLATFORM_RAW_CACHE=~/.cache/dpl/raw
export DATA_PLATFORM_CURATED_CACHE=~/.cache/data-platform-lab/research
```

[`tests/test_lab_compatibility_cache.py`](tests/test_lab_compatibility_cache.py) reads a cache
written by the lab's own code at the source commit: every entry is a hit and nothing is fetched.

**What the cache guarantees**, each tested in [`tests/test_cache.py`](tests/test_cache.py):

- `offline` reads the cache only: a miss is `NotInCache`, and the fetcher is never opened.
  `canonical` reads the cache, then opens its one fetcher once, only on a miss. After a failure,
  a `ResolutionError` with the original error as its cause, nothing else is tried. Any other
  policy is refused before anything is read, even when the entry is cached.
- A version is a full lowercase SHA-256 everywhere; `latest`, abbreviations and upper case are
  refused.
- Every read re-hashes the entry, and checks its exact length when the pin names one.
- A write goes to a temporary file in the entry's directory, is verified and fsynced, and is then
  hard-linked into place. An entry another writer linked first is re-verified, never trusted or
  overwritten.
- Limits are checked before any fetch: the pinned size against the limit for its kind (1 MiB for
  catalogues and 64 MiB for Parquet, the lab's; raw objects have none by default) and against
  the optional total budget. A catalogue, pinned by its SHA-256 alone, is checked on the length
  its location declares, before its body is read. An entry over a limit is `PolicyRefused`;
  nothing is evicted.
- Messages keep only a URL's scheme, host, port and path, and mask credential-like assignments,
  so they never show a credential, a token, a signed URL or a query string.

**A corrupt entry fails closed, and only `invalidate` removes it.** ADR 0006 says a mismatch
deletes the entry; the lab's code fails closed without deleting it. This package keeps the
code's behaviour: a corrupt entry raises `VerificationFailed` and stays where it is, not
deleted, fetched again or replaced, so the evidence survives. `Cache.verify()` reports it, and
`Cache.invalidate(sha256)` is the only operation that removes an entry.

### A2: registry transport

| Module | Contents | Extra |
|---|---|---|
| `data_platform_access.transports.registry` | the public registry `DiogoRibeiro7/data` at pinned commits as a raw-file transport: `RegistryLocation`, `RegistryFile`, `RegistryTransport`, `registry_opener`, `registry_downloads` and the errors `RegistryRefused`, `RegistryUnavailable` and `RegistryVerificationError` | none |

A `RegistryLocation` is a file of the registry at a full 40-character commit, under
`datasets/<id>/`; `RegistryLocation.from_url` accepts only
`https://raw.githubusercontent.com/DiogoRibeiro7/data/<commit>/datasets/<id>/...`, exactly so
spelled, and refuses any other scheme, host, port, owner, repository or ref (a branch, a tag,
a short SHA), a `..` or otherwise unsafe path segment, a query string and a fragment, without
repeating the refused URL. A `RegistryFile` adds the SHA-256 and the size the bytes must have.

`RegistryTransport(files)` reads only the selected files. Its `open_reader(key)`, keyed by
`sha256/<digest>` like the raw mirrors, makes one `GET` of the file's canonical URL with the
User-Agent `data-platform-access`, refuses a redirect instead of following it, reads at most one
byte past the pinned size, and compares the SHA-256 with the pin before it yields the bytes.
A size limit (`max_bytes`) is checked before any request. Connection failures, timeouts and
HTTP 429 and 5xx answers are retried against the same URL, four attempts at most; nothing else
is retried and no other location is tried. The opener is injectable, so tests use no network.
`registry_downloads(report)` counts the files a raw-contract materialisation report says came
from the registry.

The transport replaces the public-registry transport of the Medium-Blog research repository and
behaves like it; see [PROVENANCE.md](PROVENANCE.md#a2-registry-transport) for what differs.
The tests' network guard (`tests/support/network_guard.py`) blocks every socket connection
except to an allow-list of host names.

### A3: contracts

The two contract formats research projects pin, copied from `data-platform-lab`, so every
contract the lab reads reads here to the same identity, resolves to the same report and fails
with the same error. Reading a contract checks the whole document, with no network access,
before anything is resolved. Both modules build on the lakehouse: its archive catalogue and its
raw mirror resolver.

| Module | Contents | Extra |
|---|---|---|
| `data_platform_access.contracts.article` | the article-data contract (`article-data-v1`): `read_contract(path) -> ArticleContract` (the article ID, the SHA-256 of the file's exact bytes, and one to 100 `ArticleDependency` aliases, each a lakehouse `DatasetPin`) and `resolve_contract(catalog, contract) -> dict[str, object]` (every pin loaded and verified through a lakehouse `DataCatalog`, with its `describe()` record and cached path); errors are the lakehouse's `ResearchDataError` | none |
| `data_platform_access.contracts.raw` | the public registry's file-list contract (schema version 1, canonical layer): `read_raw_contract(path) -> RawContract` (the dataset, the full commit, `contract_sha256`, and the `ContractFile`s, each a registry path, a workspace destination and a lakehouse `RawPin`) and `resolve_raw_contracts(resolver, contracts, workspace) -> dict[str, object]` (the batch materialised in a workspace through a lakehouse `RawResolver`); errors are the lakehouse's `RawDataError` | none |

The JSON schema ships with the package, at
`importlib.resources.files("data_platform_access.contracts") / "schemas" / "article-data-v1.schema.json"`,
and [`docs/examples/article-data.example.json`](docs/examples/article-data.example.json) is an
example contract. The code checks documents itself and never loads the schema. It is stricter
than the schema in four ways ([`tests/test_contracts_schema.py`](tests/test_contracts_schema.py)):
`schema_version` must be the integer 1 (JSON Schema accepts 1.0), aliases must be unique, and a
table and columns of a v1 model must exist in the lakehouse's model definitions.

**Article contracts.** Catalogue and Parquet pins are full SHA-256s; `latest`, branches, short
or upper-case digests are refused when the contract is read. `resolve_contract` reads through
the catalogue it is given: one built without a store is offline, opens no archive, and fails on
a miss. A Parquet pin that disagrees with its catalogue fails, and no other version is tried.
Every table is verified against its pin; a corrupt cached table fails closed and stays as it
is. A contract is read within 1 MiB.

**Raw contracts.** A contract names the registry `DiogoRibeiro7/data` at a full 40-character
commit, and each file's URL must be under
`https://raw.githubusercontent.com/DiogoRibeiro7/data/<commit>/datasets/<dataset>/` with no
query or fragment; URLs are checked, never contacted. Destinations are relative paths that are
safe on POSIX and Windows. Before any request, the whole batch is checked: conflicting
destinations (also by case) and byte counts, files overlapping directories, destinations inside
the cache, and existing files, which are verified. Each file is then resolved once, by the
resolver (its cache, then its one mirror on a miss), and copied, verified, to a temporary file
that is hard-linked into place; an existing destination is verified and reused, never
overwritten. A contract is read within 4 MiB. The report lists each file's transport
(`workspace`, `cache` or `r2`, the lakehouse resolver's name for its mirror) and counts
`unique_destinations`, `workspace_reused`, `r2_downloads` and `cache_hits`.

**Raw contracts and the registry transport.** `contracts.raw` keeps the lab's URL check, which
reads a URL after Python's URL parser has normalised it. `RegistryLocation` (A2) is stricter, so
some URLs a contract may hold are refused there: an empty query or fragment (`?`, `#`), a
scheme in another case (`HTTPS:`), control characters or spaces before the URL, a tab, carriage
return or line feed inside it, a percent-encoded owner, repository or commit, and a `%2F` ending
the commit
([`tests/test_lab_compatibility_contracts.py`](tests/test_lab_compatibility_contracts.py)). The
raw facade (A5) refuses such a file with a clear error before any request; it never falls back
to another transport.

The lab's command-line glue for these contracts (`research/contracts_cli.py` and
`research/raw_contracts_cli.py`) stays in the lab; the client (A4) and the raw facade (A5) are
this package's entry points to them.

### A4: client

Discovery and verified retrieval of the lakehouse's curated tables, as Arrow, and article
contracts resolved through them. The client is the entry point to the cache (A1) and the raw
facade (A5) as well. It reads the curated research archive: content-addressed catalogues
(`catalog/v1/<sha256>.json` for the v1 models, `catalog/v2/<sha256>.json` for generic Silver
tables) and the Parquet tables they pin (`parquet/v1/<sha256>.parquet`), through the
lakehouse's own catalogue code.

| Module | Contents | Extra |
|---|---|---|
| `data_platform_access.client` | `DataClient`; `ArchiveLocation`, the one curated archive (`ArchiveLocation.local(directory)` or `ArchiveLocation.r2(*, settings=None, settings_root=None, bucket=None, endpoint=None)`); `DatasetVersion`, one table at one catalogue version (`dataset_id`, `version`, `artifact_sha256`, `size_bytes`, `rows`, `layer`, `description`, `columns`, `sources`, `describe()`) | none |
| `data_platform_access.outputs` | `Output`, `Filter` and `SelectionError`; the checks of `columns`, `filters`, `output` and `batch_size`; filters compiled to `pyarrow.compute` expressions; verified Parquet bytes read and converted to the requested output | `pandas`, `polars`, each for its own output only |

```python
from data_platform_access.client import DataClient

client = DataClient.from_env()
for item in client.search("annual observations"):
    print(item.dataset_id, item.version, item.size_bytes, item.columns)
result = client.load(
    "example.observations",
    version="<the catalogue's full SHA-256, from versions()>",
    columns=["year", "value"],
    filters=[("year", ">=", 2020)],
)
table, metadata = result.value, result.metadata
```

`DataClient`:

- `DataClient(*, cache: CacheConfig | Cache, archive: ArchiveLocation | None = None,
  raw_transport: RawTransportFactory | None = None, policy: Policy | str = Policy.CANONICAL,
  require_least_privilege: bool = False)`, and
  `DataClient.from_env(environ=None, *, policy=None, raw_transport=None)`;
- `list(*, layer=None, source=None, column=None, policy=None)`,
  `search(query, *, policy=None, **filters)` and `versions(dataset, *, policy=None)`, each a
  `tuple[DatasetVersion, ...]` in the lakehouse's order (v1 catalogues, then v2, then the
  partitioned v3 ones of A6, each by identity, never by date); `search` matches every word of
  the query as the lakehouse's `DataCatalog.search` does;
- `describe(dataset, *, version, policy=None) -> dict[str, object]`, the lakehouse's
  `TableEntry.describe()` record, for which only the catalogue is read;
- `load(dataset, *, version, columns=(), filters=(), output="arrow", policy=None) -> Retrieved[Any]`,
  with the outputs `arrow`, `batches`, `records`, `pandas`, `polars` and `path` (the verified
  cache file, which takes no columns or filters);
- `stream(dataset, *, version, columns=(), batch_size=65_536, policy=None) -> Retrieved[Iterator[pyarrow.RecordBatch]]`;
- `resolve_contract(path, *, policy=None) -> Retrieved[dict[str, object]]`: an article-data-v1
  contract (A3), every pinned table verified into the cache, the value the lab's report and the
  metadata one record per dependency;
- `cache` (A1's `Cache`: `usage`, `verify`, `invalidate`, `stats`), `raw` (A5's `RawFiles`, over
  the same cache, with `raw_transport` and the client's policy), `archive`, `policy` and
  `require_least_privilege`.

`tables` is A6's `Tables`, for partitioned tables (below).

**Configuration.** `DataClient.from_env` reads these variables and no others; empty values count
as unset, and a missing or invalid one raises data-platform-core's `ConfigurationError`, which
names it and never shows its value:

| Variable | Meaning |
|---|---|
| `DATA_PLATFORM_CACHE_DIR`, `DATA_PLATFORM_RAW_CACHE`, `DATA_PLATFORM_CURATED_CACHE` | where the cache lives (A1, above); `DATA_PLATFORM_CURATED_CACHE=~/.cache/data-platform-lab/research` reuses the lab's research cache |
| `DATA_PLATFORM_POLICY` | the client's policy: `offline` or `canonical` (the default); the other four names are `PolicyNotSupported` |
| `DATA_PLATFORM_ARCHIVE` | the curated archive: `local` or `r2`; unset, there is none, and a `canonical` miss is `NotInCache` |
| `DATA_PLATFORM_ARCHIVE_ROOT` | the directory of a `local` archive, as the lakehouse's `LocalBlobStore` writes it; never created |
| `DATA_PLATFORM_REQUIRE_LEAST_PRIVILEGE` | `1` or `true` refuses an archive credential broader than the read-only one; `0`, `false` or unset uses it and records `least_privilege: false` |

The R2 archive's bucket, endpoint and credentials are not read by the client. Connectors'
`curated-read` role resolves them, from the same environment, when the archive is first needed:
`DPL_CURATED_BUCKET`, `DPL_CURATED_ENDPOINT` (or `R2_ACCOUNT_ID`), and the read-only pair
`DPL_CURATED_READ_ACCESS_KEY_ID` and `DPL_CURATED_READ_SECRET_ACCESS_KEY` or, failing that, the
publisher pair `DPL_CURATED_ACCESS_KEY_ID` and `DPL_CURATED_SECRET_ACCESS_KEY`, which is not
least privilege. The legacy settings (`DPL_S3_BUCKET`, `DPL_S3_ENDPOINT_URL`, `AWS_*`) are never
used. The raw facade's transport is selected in code, not by a variable.

**What it guarantees**, each tested in [`tests/test_client.py`](tests/test_client.py),
[`tests/test_contracts_article_generic.py`](tests/test_contracts_article_generic.py) and
[`tests/test_outputs.py`](tests/test_outputs.py):

- **One location, no fallback.** `offline` reads the verified cache only and never constructs an
  archive store; a miss is `NotInCache`. `canonical` reads the cache, then exactly one location,
  the `ArchiveLocation` the client was given, constructed only when a read misses or a discovery
  lists the archive, at most once per call. Every other policy is `PolicyNotSupported`, even
  when the entry is cached. After a failure (a missing object or a service error, a
  `ResolutionError`; other bytes or another length, `VerificationFailed`, with nothing stored)
  the call fails and nothing else is tried.
- **No version substitution.** A version is the catalogue's full lowercase SHA-256, checked
  before anything is read; `latest`, prefixes and upper case are refused. A catalogue that does
  not hold the table fails, and `versions` lists every version without marking one as the
  latest. In an article contract, a Parquet pin that disagrees with its catalogue fails before
  any table is fetched.
- **Every read verified.** Catalogues and tables go through A1's cache (each read re-hashed;
  each fetch checked on its declared length and its SHA-256 before it is linked into place), and
  the bytes a result is built from are hashed once more as they are read, so what is parsed is
  what was verified. A corrupt entry fails closed: it is not deleted, fetched again or replaced
  until `cache.invalidate` removes it.
- **Limits before any fetch.** A table's size, from its catalogue entry, is checked against the
  cache's Parquet limit and its budget before the table is requested; an article contract's
  tables are checked together. A column the table does not have is refused before the fetch.
- **Least privilege.** Each archive read records `least_privilege` (true for the read-only pair,
  false for the publisher pair; `null` for the cache and a local archive). With
  `require_least_privilege` or `DATA_PLATFORM_REQUIRE_LEAST_PRIVILEGE=1`, the publisher pair is
  `PolicyRefused` before any request.
- **Sanitised errors.** Errors are `AccessError`s naming the policy and the locations tried
  (`cache <directory>`, `archive <directory>` or `archive (curated-read role)`); one that wraps
  the lakehouse's, connectors' or a store's error keeps it as `__cause__` and names only its
  type and the settings involved, never a value, a credential, a signed URL or a query string.
  An `ArchiveLocation`'s representation shows no setting.
- **Evidence.** Every result carries `RetrievalMetadata`: transport `cache` or `archive`,
  `from_cache`, `verified`, the catalogue and Parquet SHA-256s, the size, the policy, the
  provider (`local` for the cache and a local archive, `cloudflare-r2` for R2) and the role
  `canonical`.

**Outputs.** Filters are `(column, operator, value)` triples with `==`, `!=`, `<`, `<=`, `>`,
`>=` or `in` (a list, tuple or set of at most 100,000 values), compiled to `pyarrow.compute`
expressions that must all hold; there is no SQL. `None` is refused as a value, and a comparison
with a null cell is never true. `columns` projects in the given order; a filter may use a column
that is not projected. A value the column's Arrow type cannot hold is a `SelectionError`. pandas
and polars are imported only for their output; without the extra, `load` raises
`dataexcept.DependencyError` naming the extra before anything is read.

**Scenario A** ([`tests/acceptance/test_scenario_a.py`](tests/acceptance/test_scenario_a.py)):
a synthetic generic Silver batch of two example tables, curated and published as a v2 catalogue
into a local archive by the lakehouse's own code (DuckDB, a development dependency only); then,
with the network guard allowing nothing: `canonical` from an empty cache discovers the tables
and loads both with one archive read per artifact; again, every read is a cache hit and no store
is constructed; `offline` loads the same tables from the cache alone; `offline` from an empty
cache is `NotInCache`; a corrupt entry fails closed until `cache.invalidate`, after which
`canonical` fetches it again; a wrong version fails with nothing substituted. The same retrieval
runs from the R2 archive, through connectors' `S3BlobStore` and the `curated-read` role against
an in-memory S3 client: bounded GETs, one location, the least-privilege flag and sanitised
errors. The metadata of each step is frozen in
[`tests/golden/scenario-a-v1.json`](tests/golden/scenario-a-v1.json), with the SHA-256s and sizes
DuckDB produced replaced by names.

### A5: raw facade

Raw registry files by SHA-256, and the materialisation of pinned raw contracts into a research
workspace, through the verified cache and one transport the caller selects. It works on its
own, without a client.

| Module | Contents | Extra |
|---|---|---|
| `data_platform_access.raw` | `RawFiles(cache, *, transport=None, policy=Policy.CANONICAL)`, with `resolve(sha256, size_bytes, *, policy=None) -> Retrieved[Path]` and `materialise(contracts, workspace, *, policy=None, layout=None) -> Retrieved[dict[str, object]]`; `RawTransportFactory`, made by `RawTransportFactory.registry(...)` (the public registry) or `RawTransportFactory.mirror(...)` (the private raw mirror); `ProjectLayout(project, flat=False)` | none |

```python
from pathlib import Path

from data_platform_access.cache import Cache
from data_platform_access.raw import RawFiles, RawTransportFactory
from data_platform_access.transports.registry import registry_downloads

files = RawFiles(Cache.from_env(), transport=RawTransportFactory.registry())
result = files.materialise([Path("data_sources/example.json")], Path("."))
print(registry_downloads(result.value), [record.transport for record in result.records])
```

**The transport is explicit.** There is no default: without one, a cache miss is `NotInCache`.
`RawTransportFactory.registry()` reads each file from the one URL its contract pins, through the
A2 transport; it serves files by URL, so `resolve`, which has a SHA-256 alone, refuses a miss
rather than guess a location. `RawTransportFactory.mirror()` opens the private mirror through
the lakehouse's `raw.cli.open_registry_mirror` with the `raw-mirror-read` role and its
read-only `DPL_MIRROR_*` key pair; the legacy `AWS_*` pair is refused. The transport is built
only on a cache miss under `canonical`, at most once per call, and never under `offline`.

**`materialise`** reads every contract with `contracts.raw.read_raw_contract` and runs
`contracts.raw.resolve_raw_contracts` over an adapter with the shape of the lakehouse's
`RawResolver`, backed by the cache, so the report is the lab's: each file's transport
(`workspace`, `cache`, `r2` for the mirror, as the lab's report names it, or `registry`) and the
counts `unique_destinations`, `workspace_reused`, `r2_downloads` and `cache_hits`.
`registry_downloads(report)` is the number of files read from the registry. The metadata has one
`RetrievalMetadata` record per destination: transport `cache` (provider `local`, or `workspace`
for a file already there and verified), `registry` or `mirror`; `from_cache` set; `verified`
true.

**What it guarantees**, each tested in [`tests/test_raw.py`](tests/test_raw.py):

- `offline` reads the cache only and never builds a transport; `canonical` reads the cache, then
  the selected transport, only on a miss; every other policy is `PolicyNotSupported`.
- Every file's `url` is read again from the contract's own bytes and given to
  `RegistryLocation.from_url`, for every contract, whatever the transport and the policy. A URL
  it refuses (the A3 subsection lists the forms `contracts.raw` accepts and it does not), or one
  that names another commit or path than the contract, fails the batch before any request, with
  an error that does not repeat the URL. Nothing is normalised.
- The size of every object to fetch is checked against the cache's raw limit, and their total
  against its budget, before the first request.
- The whole batch is checked first (destinations, and existing workspace files verified), then
  every object it needs is verified into the cache, cached ones before any request, and only then
  is anything copied into the workspace. The first failure stops the batch: nothing else is
  tried and nothing is published. Objects verified before the failure stay in the cache.
- Every byte is verified, by the cache and again as it is copied; a corrupt cache entry fails
  closed and stays; existing workspace files are re-verified, never trusted or overwritten.
- Errors are `AccessError`s; one that wraps the lakehouse's, the contract module's or a
  transport's error (`RawDataError`, and the `JSONDecodeError` and `UnicodeDecodeError` that
  escape it, among them) keeps it as `__cause__` and names only its type.

**Project layout.** By default each file goes to its contract's own `target`. With
`layout=ProjectLayout(project)`, every file of every contract goes to
`<project>/data/<dataset>/<relative>` instead, where `<relative>` is its registry path below
`datasets/<dataset>`; with `ProjectLayout(project, flat=True)`, to `<project>/data/<name>`, the
last segment of that path. So a project can read a shared contract whose `target` names the
project that wrote it, as the Medium-Blog research projects do:

```python
from data_platform_access.raw import ProjectLayout

result = files.materialise(
    [Path("data_sources/example.json"), Path("data_sources/shared.json")],
    Path("."),
    layout=ProjectLayout("example-study"),
)
# datasets/example/raw/values.csv -> example-study/data/example/raw/values.csv
```

Only destinations move: the datasets, pins, sizes and registry paths are the contracts', the
report and metadata keep their shape with each `path` rebased, and the cache and transport are
the same, so nothing is downloaded twice. Every guarantee above holds unchanged. Refused before
anything is requested or written, each with a `ResolutionError` that names the contract and the
file by position and repeats no registry path, destination or URL: a local alias (a local path
that is not the file's registry path below its dataset, which needs an explicit, reviewed
mapping, not supported), a destination that would leave the workspace (absolute, on a drive, or
with `..`), and two files at one destination, compared without case, with different pins or
spellings (which `flat` makes possible). The `project` is one path segment that POSIX and
Windows both keep as given: ASCII letters, digits, `-`, `_` and `.`, not ending in `.` (Windows
would drop the dot and move the files), and not a Windows device name (`CON`, `PRN`, `AUX`,
`NUL`, `COM1` to `COM9`, `LPT1` to `LPT9`, with or without an extension, in any case);
another is refused when the layout is made.

**Scenario J** ([`tests/acceptance/test_scenario_j.py`](tests/acceptance/test_scenario_j.py)):
a synthetic research project materialised through access instead of a checkout of the lab, with
the network guard allowing nothing: every object downloaded once from an injected registry
opener; a fresh workspace served by the cache with no transport built; `offline` from the cache
alone; `NotInCache` from an empty cache; a tampered or wrong-length file failing, never cached,
with nothing published or retried; and every URL in A2's `STRICTER` list refused before any
request. Then a project layout: a project's own contract and a shared one, whose target names
another project, placed in the project's layout with the same pins and counts, and `offline`
afterwards reusing the workspace or the cache with no transport built.
It also runs A2's frozen Medium-Blog materialisations, which download the same files here. No
Medium-Blog code, workflow or data is used.

### A6: partitions

Selected partitions of a partitioned table, verified, as one Arrow table. The lakehouse archives
a partitioned table in a version 3 catalogue (`catalog/v3/<sha256>.json`): an integer partition
column, the table's Parquet shards (`parquet/v1/<sha256>.parquet`, one or more per partition
value, by row count and size) and its partition set, the SHA-256 of that shard inventory. A read
pins the catalogue and the partition set, and only the selected values' shards are read, through
the lakehouse's own `archive.partitioned` code.

| Module | Contents | Extra |
|---|---|---|
| `data_platform_access.client` | `Tables`, as `DataClient.tables`, with `partitions(dataset, *, version, partition_set, values=(), output="arrow", policy=None) -> Retrieved[Any]`; `DatasetVersion` gains `partition_set`, `partition_column`, `partition_values` and `partitioned` (the lakehouse's `PartitionedEntry`), set for a partitioned table, and `DatasetVersion.from_partitioned` | none |
| `data_platform_access.outputs` | `read_shards`, verified shards of one table read as one Arrow table in the given order; `SelectionError` also refuses the `path` output for several shards | none |

```python
from data_platform_access.client import DataClient

client = DataClient.from_env()
(pinned,) = [item for item in client.versions("example.measurements") if item.partition_set]
result = client.tables.partitions(
    "example.measurements",
    version=pinned.version,
    partition_set=pinned.partition_set,
    values=[2020, 2022],
)
table, metadata = result.value, result.records  # one record per shard read
```

**Discovery.** `list`, `search` and `versions` show partitioned tables after the v1 and v2 ones,
through the lakehouse's `PartitionCatalog` over the verified cache: under `canonical` with an
archive, `catalog/v3/` is listed and every catalogue there verified into the cache, as `catalog/v1/`
and `catalog/v2/` are. A partitioned `DatasetVersion` has `partition_set` (the value
`partitions` takes), `partition_column` and `partition_values`; its `artifact_sha256` is the
partition set, its `size_bytes` the size of all its shards, and `describe()` the lakehouse's
`PartitionedEntry.describe()` record. `load`, `stream` and `describe` refuse a version whose
catalogue is cached as a partitioned one, and name `tables.partitions`, before anything is read.

**What it guarantees**, each tested in [`tests/test_partitions.py`](tests/test_partitions.py), on
the client's rules (A4):

- **One location, no fallback.** `offline` reads the cache only and never constructs an archive
  store; a miss (the catalogue or a shard) is `NotInCache`. `canonical` reads the cache, then
  the client's one archive, opened only on a miss, at most once per call. Every other policy is
  `PolicyNotSupported`, even when everything is cached. After a failure (a missing shard, an R2
  service error) the call fails and nothing else is tried.
- **No substitution.** `version` and `partition_set` are full lowercase SHA-256s, checked
  before anything is read. The catalogue is read verified and parsed by the lakehouse's
  `parse_partitioned`, which checks its identity and every table's partition set against its
  shard inventory. A pinned partition set that is not the table's, a value with no partition, or
  a catalogue without the table fails before any shard is fetched, and nothing else is tried.
- **Every read verified.** Each selected shard goes through A1's cache (its declared length and
  SHA-256 checked before it is linked into place), so a shard changed in the archive is never
  cached or returned. Then the lakehouse's `PartitionCatalog.load` runs over the cache with no
  store, checks the pin and the values again and re-verifies every selected shard, and the
  bytes the result is built from are hashed once more as they are read. A corrupt cached
  catalogue or shard fails closed until `cache.invalidate` removes it.
- **Limits before any fetch.** Each selected shard against the cache's Parquet limit, and the
  shards to fetch together against its budget, before the first shard is requested; cached
  shards are not counted again.
- **Arguments first.** `values` is a sequence of distinct integers (not a string, a set or a
  bool); the `path` output is a `SelectionError`, as the shards are several files; a missing
  pandas or polars extra is a `DependencyError`. Each is refused before anything is read.
- **Order and evidence.** The shards are concatenated in the catalogue's order (by partition
  value, then part), whatever the order of `values`; no values reads every partition. The
  metadata is a tuple of `RetrievalMetadata`, one per shard read in that order, with the
  catalogue as `catalog_sha256` and the shard as `artifact_sha256`, and `least_privilege` as for
  `load`.

**Scenario E** ([`tests/acceptance/test_scenario_e.py`](tests/acceptance/test_scenario_e.py)): a
synthetic example table of six rows with an integer partition column (`year`, three values),
curated, cut into shards and published as a v3 catalogue into a local archive by the lakehouse's
own code (DuckDB, a development dependency only); then, with the network guard allowing nothing:
`canonical` from an empty cache discovers the table and its partition set and reads 2020 and
2022, with one archive read per selected shard and none for 2021; again, every read is a cache
hit and no store is constructed; `offline` reads the same partitions from the cache alone, and
2021 is `NotInCache` with no store constructed; a shard changed in the archive fails
verification, is neither cached nor returned, and nothing else is tried; a wrong version, an
unknown partition set and an unknown value each fail before any shard is fetched. The same read
runs from the R2 archive, through connectors' `S3BlobStore` and the `curated-read` role against
an in-memory S3 client: one bounded GET per selected shard. The metadata of each step is frozen
in [`tests/golden/scenario-e-v1.json`](tests/golden/scenario-e-v1.json), with the SHA-256s and
sizes DuckDB produced replaced by names.

### A7: placements, targets and router

Where the tables of an accepted version are, and which of those locations a read may use
([ADR 0005](https://github.com/DiogoRibeiro7/data-platform-lab/blob/main/docs/architecture/adr/0005-catalogue-and-registry-authority.md)
and [ADR 0006](https://github.com/DiogoRibeiro7/data-platform-lab/blob/main/docs/architecture/adr/0006-retrieval-policies-and-cache.md)).
A **placement catalogue** (catalogue schema version 4, `catalog/v4/<sha256>.json`) names a v1 or
v2 base catalogue by its full SHA-256 and lists, for every table of that base, the locations that
hold it. Its own SHA-256 is a new catalogue identity, pinned like any other. It copies none of the
base's entries: the base, its identity and bytes, the v1 and v2 key layouts and the lakehouse's
parsers are unchanged, and adding, removing or moving a location makes a new placement identity
over the same table hashes. `load` and `stream` take a placement identity as `version`; the
**router** chooses the location under the call's policy, and **targets** turn a location's logical
provider ID into something that can read it, from local settings only.

| Module | Contents | Extra |
|---|---|---|
| `data_platform_access.placements` | `encode(base, tables) -> bytes`, pure and deterministic; `read_manifest(raw, identity) -> PlacementManifest`, `bind(manifest, entries) -> PlacementCatalogue` and `parse(raw, identity, base) -> PlacementCatalogue`; `BaseCatalogue`, `TablePlacement`, `Location`, `Receipt`, `Placement`; `identity_of`, `key`, `logical_name`; `PlacementError` | none |
| `data_platform_access.targets` | `Targets(environ=None)`: `providers()`, `setting(provider_id)`, `open(location, *, require_least_privilege=False)`; the readers' extension point, keyed by engine and format (`READERS`, `ReaderSpec`, `register_reader`, `reader_for`), with the object-storage reader of Parquet artifacts (`ObjectStoreReader`, `ArtifactReader`); `TargetError`, `TargetRefused` | none |
| `data_platform_access.router` | `Router(targets=None, *, health=None, measurements=(), large_read_bytes=LARGE_READ_BYTES)`: `route(request, placement, *, cache_location) -> Route` and `read(route, attempt, *, cache_location)`; `Request`, `Route`, `Assessed`, `Health` | none |
| `data_platform_access.client` | `DataClient(..., router=None)` and `DataClient.router`; `load` and `stream` take a placement identity as `version`, and `provider=` under `remote`; `from_env` gives the client a router when `DATA_PLATFORM_TARGETS` is set | none |

A7 also adds `ROUTED_POLICIES` and `require_routed` to `policy`, `EntryKind.CATALOGUE_V4` and
`Cache.resolve_routed` to `cache`, and `QuotaRefused` (a `PolicyRefused`) to `errors`.

```python
from data_platform_access.cache import CacheConfig
from data_platform_access.client import ArchiveLocation, DataClient
from data_platform_access.router import Health, Router
from data_platform_access.targets import Targets

router = Router(
    Targets(),  # the targets of DATA_PLATFORM_TARGETS, read when a location is first opened
    health={"example-a": Health.DEGRADED},  # every other provider's health is unknown
    measurements=[],  # the deployment's quota measurements: none, so every quota is unknown
)
client = DataClient(
    cache=CacheConfig.from_env(),
    archive=ArchiveLocation.r2(),
    router=router,
)
pinned = "<the placement catalogue's full SHA-256>"
result = client.load("example.counts", version=pinned)  # the canonical location
result = client.load("example.counts", version=pinned, policy="preferred")
result = client.load("example.counts", version=pinned, policy="remote", provider="example-b")
(record,) = result.records  # provider_id and role of the location read; transport "archive"
```

A placement catalogue is the lakehouse's canonical JSON of exactly this shape (each table in
dataset order, its canonical location first, then by provider):

```json
{"base": {"catalog_sha256": "<64 hex>", "namespace": "catalog/v2"},
 "schema_version": 4,
 "tables": [{"content_sha256": "<64 hex, or null>", "dataset_id": "example.counts",
             "parquet_sha256": "<64 hex>",
             "locations": [{"engine": "s3", "format": "parquet", "provider_id": "example-a",
                            "receipt": {"parquet_sha256": "<64 hex>", "reference": "<64 hex>"},
                            "role": "canonical"},
                           {"engine": "example-sql", "format": "table",
                            "provider_id": "example-b",
                            "receipt": {"content_sha256": "<64 hex>", "reference": "<64 hex>"},
                            "role": "serving"}]}]}
```

A location has exactly a `provider_id`, an `engine`, a `format` (logical names: lowercase words of
letters and digits joined by hyphens), a `role` (`canonical` or `serving`) and a `receipt`: the
hash an independent verification found, named by what it verified, and a `reference`, the SHA-256
of the receipt record. Each table has exactly one canonical location, of format `parquet`, whose
receipt is its Parquet artifact's SHA-256 (`TableEntry.parquet_sha256` of the base entry).

**Serving copies.** A serving location is a copy a read may use instead of the canonical one, and
its receipt says how every read verifies it. A copy of format `parquet` is the artifact itself,
byte for byte: its receipt is the artifact's SHA-256 (`parquet_sha256`), and every read verifies
its bytes again into the cache. A copy in another engine and format, read as rows (the
relational, document and analytical readers of A8 to A10), has a `content_sha256` receipt: the
table's **canonical content hash**, core's `canonical_sha256` over its column names and rows
(independent of row order, and normalising each driver's value types), which is the hash
connectors' publication plans compute, their verification gates recompute over the rows read
back, and their acceptance ledgers record as `content_sha256`. Neither a v1 nor a v2 base records
it (`TableEntry` has `parquet_sha256`, `vintage_sha256` and, for v1, `model_sql_sha256`), so the
placement catalogue records it for each table, as `content_sha256`: always written (`null` for a
table that records none), part of the canonical form and so of the identity, and required as soon
as one of the table's locations has a `content_sha256` receipt. A content receipt is refused on a
location of format `parquet` (canonical or serving), on a table that records no
`content_sha256`, and when it differs from the table's; each refusal names the location by its
logical names and repeats no value. Every read of such a copy verifies its rows again by that hash
before anything is returned, and filters and projections are applied only after that (A7b,
below). A publisher computes the hash from the table's canonical Parquet with
`content.content_sha256_of_parquet`, and a deployment proves a placement catalogue's hashes before
research pins it with `DataClient.verify_placements`.

**Targets.** A location never names where it is; a machine does, in its environment, read when a
location is first opened and never before:

| Variable | Meaning |
|---|---|
| `DATA_PLATFORM_TARGETS` | the providers this machine has targets for, as provider IDs separated by commas; a provider it does not list has none |
| `DATA_PLATFORM_TARGET_<PROVIDER>` | the target of one listed provider (`example-a` is `DATA_PLATFORM_TARGET_EXAMPLE_A`): `local:<directory>`, an existing directory laid out as the curated archive (`parquet/v1/<sha256>.parquet`), never created; `s3:curated-read`, connectors' `curated-read` role resolved from the environment as the R2 archive's is; or `s3:curated-read:<PREFIX>`, the same role from the variables that start with `PREFIX` (`EXAMPLE_B_DPL_CURATED_BUCKET` and so on), so that two providers can be two buckets |

A target names a kind, a role, a settings prefix or a path, never a credential. Errors name the
variables to fix, never a value; a location is named by its logical names only (`location
example-a (canonical, s3/parquet)`), and the metadata by its provider ID and role.

**The policies.**

- `offline`: the verified cache only. A miss is `NotInCache`; no health, quota, target or store is
  consulted or built.
- `canonical`: the cache, then the table's one canonical location. If it is refused or fails, the
  call fails, and nothing else is tried.
- `preferred`: the cache, then any listed location (each has its own matching receipt, or the
  catalogue would not have been read): healthy before degraded before unknown, then by quota
  headroom, then in the catalogue's order. It moves to the next only after a location failed (an
  error reading it, or bytes that do not verify); never to another version, the archive's copy or
  the registry. A refusal of the client's own (least privilege, the cache's limits) stops it.
- `remote`: the cache, then only the location the call names with `provider=`.
- `local` (A10b): exactly as `canonical`.
- `hybrid`: `PolicyNotSupported`, never replaced by another policy.

A version is recognised as a placement catalogue when the cache holds it as one or, for a client
with a router and an archive, under `canonical`, `local`, `preferred` and `remote`, when the
archive does:
one read of `catalog/v4/<sha256>.json`, skipped for a version the cache holds as another
catalogue, and an archive without it means a v1 or v2 version, read exactly as before through the
store already opened. The placement catalogue and its base are read from the cache, then the
archive, under the call's policy, verified, parsed and bound: every table of the base and only
those, with the base's Parquet SHA-256s. `preferred` and `remote` remain `PolicyNotSupported` for
v1 and v2 versions, the client's default policy is `offline` or `canonical`, and `describe`,
`list`, `search`, `versions`, `resolve_contract` and `tables.partitions` do not read placement
catalogues (`describe` refuses a cached one). A client without a router reads a placement
catalogue's tables from the cache only.

**Gates.** On a miss, a location is read only if it passes, in this order: a reader is installed
for its engine and format; its provider, if registered with connectors' `install_providers`, is
not `inactive` and does not document the reader's capability as `unsupported`; its health is not
`unavailable` (health is an input, a mapping or a callable; the default is `unknown`, which is not
healthy); and its quota allows the read. Quotas are connectors' `assess` over the measurements the
deployment supplies (none by default) and core's threshold policy: at or above 95% of any quota a
non-essential read is refused (research reads are not essential), at or above 85% a large one
(16 MiB or more, `LARGE_READ_BYTES`), and a large read needs every quota measured below 85%:
unknown usage is unknown, never zero, and a lower bound or estimate does not establish capacity;
a provider that is not registered has unknown usage. A refusal by quota is `QuotaRefused`, naming
the policy, the provider and the reason. The router never registers, activates or changes a
provider, and never raises a quota.

**What it guarantees**, each tested in [`tests/test_placements.py`](tests/test_placements.py),
[`tests/test_targets.py`](tests/test_targets.py), [`tests/test_router.py`](tests/test_router.py),
[`tests/test_client_placements.py`](tests/test_client_placements.py) and Scenarios G, H and I:

- **No silent fallback.** No other location unless the policy allows it and that location is
  listed with its own receipt; never the archive's copy of a table, an upstream source or the
  registry.
- **No version substitution.** Identities are full SHA-256s; a placement catalogue whose bytes do
  not hash to its identity, whose base is in the wrong namespace or does not resolve, or whose
  table hash disagrees with its base is refused, and no other version is tried.
- **No unverified serving copy.** A location without a receipt that matches its base table is
  refused when the catalogue is read, and every location's bytes are verified into the cache by
  their Parquet SHA-256 before they are returned; a serving copy read as rows is verified by the
  table's content hash (A7b).
- **No endpoint or account data.** A location has exactly its five keys, of logical names; values
  shaped like URLs, hosts, buckets, paths, e-mail addresses, account, project or key identifiers
  are refused, and no message shows a refused value.
- **Lazy targets.** Making a router or targets reads no setting; `offline` and cache hits build
  nothing, and a target is built only for the location being read.
- **Gates.** Quota at or above each threshold refuses as above; unknown is neither zero nor
  healthy.
- **Clean errors.** Every failure names the policy and every location tried, keeps the underlying
  error as `__cause__`, and shows no credential, host, bucket, directory, signed URL or query
  string.
- **v1 and v2 unchanged.** Their reads, metadata and the Scenario A, E and J goldens are as before;
  the metadata of a placement read is the same `RetrievalMetadata` (schema version 1), with the
  placement identity as `catalog_sha256` and the chosen location's provider ID and role (rows
  read from a serving copy are schema version 2, A7b).

**Scenarios G, H and I** ([`tests/acceptance/`](tests/acceptance)), with the network guard
allowing nothing and local directories as providers P1 and P2. G: three placements of one base
(P1; P1 and a serving P2; P2 canonical and a serving P1) are three identities over the same table
hashes; the same research call with each pin returns identical bytes, the old pin still reads P1
(with or without P2), and only the pin changes in the metadata. H: with P1 losing the object or
reported unavailable, `canonical` fails naming the policy and P1; `preferred` reads P2 when the
pinned placement lists it with its own receipt, and fails when it does not, or when P2's bytes do
not verify; no case reads another version (the archive holds one), the archive's copy or the
registry. I: quotas at and above 85% and 95%, unknown and lower-bound usage and an unregistered
provider refuse as above, under `canonical`, `preferred` and `remote`; cached tables are served
under `canonical` and `offline` without consulting the quota; nothing is activated.

### A7b: content hashes for serving copies

The table's canonical content hash in a placement catalogue, the one place access computes and
checks it, the independent proof of a placement catalogue against its canonical Parquet, and the
contract the serving readers of A8 to A10 implement, wired into the client: `load` and `stream`
read a serving copy of rows through whatever `RowReader` is registered for its engine and format,
so a reader only registers itself and never touches the client or the router. No reader of rows
is registered here, but A8, A9 and A10a register the readers of their engines (TiDB and MySQL,
MongoDB, DuckDB and MotherDuck; below); a `content_sha256` location whose engine and format have
no registered reader is refused by the router's reader gate.

| Module | Contents | Extra |
|---|---|---|
| `data_platform_access.content` | `content_sha256_of(source: SourceTable) -> str`; `content_sha256_of_parquet(path, *, columns=None, rows=None) -> str` (a path or the verified bytes) and `parquet_rows`, which read the Parquet with connectors' `read_parquet_rows`, as the lakehouse's `archive.source` does; `verify_rows(column_names, rows, expected) -> None` and `ExpectedContent` (`of(placement, location)`); `ContentError` | none |
| `data_platform_access.serving` | `RowReader`, the protocol a reader of rows implements, and `ServingTable`, the table it reads; `read_serving(placement, location, reader, setting, *, policy, columns=(), filters=(), max_bytes=MAX_SERVING_BYTES, max_rows=MAX_SERVING_ROWS, locations=()) -> Retrieved`; `check_limits`; `MAX_SERVING_BYTES` (64 MiB, the cache's limit for a Parquet entry), `MAX_SERVING_ROWS` (2,000,000, the lakehouse catalogue's bound on a table), `SERVING_POLICIES`, `ARROW_TYPES`; `batches(table, batch_size)` | none |
| `data_platform_access.placements` | A7b lines: `TablePlacement.content_sha256` and `Placement.content_sha256`, written by `encode`, read by `read_manifest`, with the content receipt rules above | none |
| `data_platform_access.result` | A7b lines: `RetrievalMetadata.content_sha256`; `SCHEMA_VERSION` 2 and `SCHEMA_VERSIONS` (1, 2): a record is version 2 exactly when it carries `content_sha256` | none |
| `data_platform_access.client` | `DataClient.verify_placements(version, *, policy=None) -> Retrieved[dict]`; `load` and `stream` read a serving copy with a content receipt through its registered `RowReader` and `read_serving` | none |

**How a publisher computes `content_sha256`.** From the table's canonical Parquet, checked
against its base entry's declared columns and row count so that another file is refused rather
than hashed; or from the `SourceTable` a connectors publication plan was built from, which gives
the same hash (`PublicationPlan.build(source).content_sha256` and the document, MotherDuck and
BigQuery plans compute exactly this):

```python
from data_platform_access.content import content_sha256_of, content_sha256_of_parquet
from data_platform_access.placements import BaseCatalogue, Location, Receipt, TablePlacement, encode

content = content_sha256_of_parquet(
    "parquet/v1/<sha256>.parquet", columns=entry.definition.columns, rows=entry.rows
)
assert content == content_sha256_of(source)  # the SourceTable source_from_catalog reads from it
serving = Location(
    "example-b",
    "example-sql",
    "table",
    "serving",
    Receipt("content_sha256", content, reference),  # the hash the copy's own verification found
)
table = TablePlacement("example.counts", entry.parquet_sha256, (canonical, serving), content)
payload = encode(BaseCatalogue("catalog/v2", base_sha256), [table])
```

The receipt is the evidence of the copy's own verification (connectors' `verify` gates read the
rows back and recompute the hash), never the publisher's expectation copied: `reference` is the
SHA-256 of that receipt record.

**Proving a placement catalogue.** `client.verify_placements(version)` reads the placement
catalogue and its base as `load` does, checks the tables' sizes against the cache's limit and
budget before any is fetched, then reads each table's canonical Parquet, verified by its SHA-256,
from the cache or, under `canonical` or `local`, from its one canonical location (never a serving
copy, never another version), computes `content_sha256_of_parquet` over the verified bytes in the
base entry's declared columns and row count, and compares it with the recorded hash. It runs
under `offline` (the cache alone), `canonical` or `local` (which reads exactly as `canonical`;
its records name `local`, since A12), and refuses every other policy with
`PolicyNotSupported`; a version the cache holds as a v1, v2 or v3 catalogue is refused, and a
version that is not a placement catalogue is never replaced by its base. The first mismatch is
`VerificationFailed`, naming the table, the recorded and found hashes and how many tables verified
before it, and no later table is read. The value reports, per table, its dataset ID, Parquet
SHA-256, the content hash found and `status` (`verified`, or `unrecorded` when the catalogue
records none); the metadata has one record per table read. `load` and `stream` never run it: they
verify bytes, and a placement catalogue whose recorded hash is wrong still loads its canonical
Parquet.

**Reading a serving copy as rows.** When `load` or `stream` reaches, through the router, a
serving location whose receipt verified `content_sha256`, the table is not fetched into the
cache. Under `preferred` and `remote` only (`offline` reads the cache, and `canonical` and `local`
the canonical Parquet, so none ever reaches a serving copy), the client checks the policy, the
table's declared Parquet size against the cache's limit for a Parquet entry and its row count
against `MAX_SERVING_ROWS`, all before the location's target is opened; then `Targets.open`
builds the reader registered for the location's engine and format, which must be a `RowReader`
(another reader is a `ResolutionError`, before anything is read), and `read_serving` runs it with
the call's policy, columns and filters. A location with a Parquet receipt is read as bytes, as
before, and so is every read that needs the verified file (`output="path"`, which refuses a
serving copy of rows before anything is requested, and `verify_placements`). A cached table is
served from the cache under every policy, as before.

A `RowReader`'s `read_rows(setting, location, table)` reads **the whole table**, read-only, and
returns `(column_names, rows)`. It takes no projection, filter, limit or query.
`read_serving` runs it for one location of a placement, in this order: the arguments (a
`serving` location with a content receipt, the reader and target setting of its provider, the
columns and filters as `load` takes them), then the policy (`preferred` or `remote`, else
`PolicyRefused`) and the limits (the table's declared Parquet size and row count against
`max_bytes` and `max_rows`, `PolicyRefused`), then unknown columns, all before the reader is
called. Then the rows are verified whole with `verify_rows`: the column names against the
declared columns, in order; the declared row count; then the content hash. Any difference is
`VerificationFailed`, naming the location by its logical names, never a host, a credential or a
value read; an error the reader raises is a `ResolutionError` naming only its type. The verified
rows become a `pyarrow.Table` in the declared column order and types (`ARROW_TYPES`; the
catalogue declares no nullability, so every field is nullable), and values that verify but do
not fit their declared type are `VerificationFailed` as well.

**Filters and projections are applied after verification, never pushed down.** A subset of a
table cannot be verified against the whole table's hash, so a serving read always reads and
verifies the whole table, then filters and projects it in Arrow. The metadata is schema version
2: `RetrievalMetadata` with `content_sha256`, `role` `serving`, the location's `provider_id`,
transport `archive` (the copy is read from where it is placed, as a location's Parquet is; the
cache holds no rows) and the reader's least privilege.

Under the router, rows that do not verify are `VerificationFailed`, and an error of the reader
(or a reader that is not a `RowReader`, or a provider without a usable target) a
`ResolutionError`, so `preferred` moves on to the next location exactly as it does after bytes
that do not verify, and `remote` tries nothing else; a limit refused, or a credential broader
than least privilege when that is required, is `PolicyRefused`, which stops `preferred` as well.
`stream` builds its record batches from the verified table (`serving.batches`).

**Registering a reader of rows (A8 to A10).** A reader registers one `ReaderSpec` per engine and
format, at import or from a loader added to `targets.READERS` (run before every lookup), and
nothing else:

```python
from data_platform_core.config.providers import Capability

from data_platform_access.targets import ReaderSpec, register_reader


def example_reader(setting, environ, require_least_privilege):  # the ReaderFactory signature
    # setting: TargetSetting(provider_id, variable, kind, argument) parsed from
    #   DATA_PLATFORM_TARGET_<PROVIDER> = "<kind>:<argument>" (the argument is never shown);
    # environ: the environment the setting was read from, for the reader's own credentials;
    # require_least_privilege: the client's setting. Raise TargetError (or TargetRefused for a
    # credential broader than least privilege when it is required), naming settings, never values.
    return ExampleRowReader(setting.provider_id, ...)  # a serving.RowReader


register_reader(ReaderSpec("example-sql", "table", Capability.RELATIONAL_SQL, example_reader))
```

- `engine` and `format` are the logical names the placement catalogue's locations carry; one
  reader per pair, and registering an equal spec again is a no-op.
- `capability` is what the location's provider must offer: the router refuses a provider
  registered with connectors that is `inactive` or documents it as `unsupported`.
- The factory is called by `Targets.open(location, require_least_privilege=...)` as
  `factory(Targets.setting(location.provider_id), environ, require_least_privilege)`, only when
  that location is about to be read (after the cache, the gates and the limits), never earlier.
- It returns a `serving.RowReader`: `provider_id` (the location's), `least_privilege` (`True`
  for a read-only credential, `False` for a broader one, `None` when none is used), and
  `read_rows(setting, location, table: ServingTable)`, which returns every row of the table
  (`table.dataset_id`, `table.parquet_sha256` identify the copy; `table.columns` are the
  declared `(name, type)` pairs) as column names and rows of the Python types a Parquet reader
  gives. Any error it raises becomes a `ResolutionError` naming only its type; an `AccessError`
  is raised as it is.

**What every serving reader does** (A8's MySQL and TiDB, A9's MongoDB and A10a's DuckDB and
MotherDuck readers, aligned in A12). `offline`, `canonical` and `local` never reach a serving
copy; under the two policies that do:

| Case | Error | `preferred` | `remote` |
|---|---|---|---|
| A missing driver (PyMySQL, PyMongo, DuckDB) | the reader's factory raises `TargetError` naming `data-platform-access[<extra>]`; the client reports a `ResolutionError` (no usable target, nothing requested) | moves on to the next location | fails, naming the extra |
| No base catalogue identity (`ServingTable.catalog_sha256` is `None`) | `VerificationFailed`: the table names no base catalogue, so the ledger's catalogue cannot be checked. Refused before anything is read: no connection, no statement, no ledger query | never reached: `ServingTable.of` sets it from the base entry | never reached |
| A ledger entry for another pin only | `ResolutionError`: the ledger records no accepted copy (A9: publication) of the pin, so the copy cannot be located. Only the pin's ledger entry is asked for; the other entry is never used, and no row is read. An entry that exists but disagrees (content hash, catalogue, dataset, count) is `VerificationFailed` | moves on to the next location | fails; no other entry, table or version is read |
| Over the size or row limit | `PolicyRefused`: the declared size and row count before the target is opened, then the reader's own counts (the ledger's, and A9's collection count) before any row is read | stops; no other location is tried | fails |
| A changed copy | `VerificationFailed` from `read_serving`'s `verify_rows` (the content hash); nothing read is returned | moves on to the next location | fails |

Each reader's error is tested in [`tests/test_relational.py`](tests/test_relational.py),
[`tests/test_documents.py`](tests/test_documents.py) and
[`tests/test_analytical.py`](tests/test_analytical.py), and what `preferred` and `remote` do in
the same files, Scenarios B, C and D and
[`tests/test_client_serving.py`](tests/test_client_serving.py).

**What it guarantees**, each tested in [`tests/test_placements.py`](tests/test_placements.py),
[`tests/test_content.py`](tests/test_content.py), [`tests/test_serving.py`](tests/test_serving.py),
[`tests/test_client_serving.py`](tests/test_client_serving.py),
[`tests/test_client_verify_placements.py`](tests/test_client_verify_placements.py) and
[`tests/test_result.py`](tests/test_result.py):

- **One hash.** `content_sha256_of` and `content_sha256_of_parquet` agree with connectors' MySQL,
  document, MotherDuck and BigQuery publication plans, computed through connectors' own code, and
  with the `SourceTable` the lakehouse's `source_from_catalog` reads from a published archive.
- **No unverified content receipt.** A content receipt on a Parquet-format location, without a
  recorded `content_sha256`, or that differs from it is refused when the catalogue is read and by
  the encoder.
- **Rows verified whole.** One changed value, a missing, extra or reordered column, a missing or
  extra row are `VerificationFailed`; filters and projections only after verification.
- **Through the client.** With a fake `RowReader` registered by `register_reader`, `load` and
  `stream` under `remote` return the serving copy's rows, verified and equal to the canonical
  read, with version 2 metadata; `preferred` moves on to the canonical Parquet after a changed
  value or a reader error, `remote` does not, and `canonical` and `offline` never build or call
  the reader; the reader is always asked for the whole table in the declared columns; an
  installed reader that is not a `RowReader` is refused before reading.
- **Limits first.** The policy, size and row limits are checked before the target is opened and
  the reader called, and `verify_placements` checks the cache's limit and budget before any
  table is fetched.
- **No fallback, no substitution.** `verify_placements` reads the canonical location only, never
  a serving copy or another version, and fails on the first mismatch.
- **Clean errors.** No credential, host, bucket, target path, query string or value read appears
  in an error.
- **Metadata.** Version 1 records and goldens are unchanged; version 2 is frozen in
  `tests/golden/retrieval-metadata-v2.json`.

### A8: relational reads

Serving copies in MySQL-protocol databases (TiDB, MySQL) read as rows, verified, and
`DataClient.relational.select`. Connectors' MySQL publication (`relational.mysql.publication`)
copies a pinned table into such a database as a content-addressed table, verifies it as a
separate read-only identity (`verify`: the column type families, the row count, then core's
`canonical_sha256` over the rows read back), and only then records it in the provider's
acceptance ledger, `dpl_publications`, under the table's dataset ID and Parquet SHA-256 with the
content hash it verified. A placement catalogue lists such a copy as a `serving` location of
engine `mysql` and format `table`, with a `content_sha256` receipt (A7b). The reader here is the
read-only mirror of that `verify` gate, registered for `mysql`/`table`, so `load`, `stream` and
`select` reach it through the router like any other location.

| Module | Contents | Extra |
|---|---|---|
| `data_platform_access.relational` | `Relational`, as `client.relational`: `select(dataset, *, version, columns=(), filters=(), limit=None, policy=None, provider=None) -> Retrieved[pa.Table]`; `MySQLTableReader`, the `serving.RowReader` of engine `mysql`, format `table`, built by `tidb_reader(setting, environ, require_least_privilege)` and registered for them at import; `read_table`, `accepted_entry`, `check_families`, `expected_families`, `ordered`, `driver_installed`; `ENGINE`, `FORMAT`, `TARGET_KIND`, `READER_ROLE`, `WRITING_ROLES`, `EXTRA`, `DRIVER` | `mysql` (when a reader connects) |
| `data_platform_access.client` | A8 lines: `DataClient.relational` | none |

```python
from data_platform_access.client import DataClient

client = DataClient.from_env()  # DATA_PLATFORM_TARGETS lists example-b, a TiDB provider
pinned = "<the placement catalogue's full SHA-256>"
result = client.relational.select(
    "example.counts",
    version=pinned,
    columns=["region", "count"],
    filters=[("year", "==", 2020)],
    limit=10,
    policy="remote",
    provider="example-b",
)
table = result.value  # a pyarrow.Table, verified before it was filtered and limited
(record,) = result.records  # role "serving", provider_id "example-b", content_sha256
```

**`select`.** It reads one table at one version as `load(..., output="arrow")` does, through the
same router and policies: `version` is a placement catalogue's identity, and `provider` names the
one location `remote` reads; a v1 or v2 identity reads the canonical Parquet exactly as `load`
does, under `offline`, `canonical` or `local` (`preferred` and `remote` stay `PolicyNotSupported`
for it).
`columns` and `filters` are `load`'s, and `limit` is a positive integer or `None` (every row);
all three are applied to the verified table. The rows come in one order whatever the location
read: by every column of the result, in its order, ascending, nulls last (`ordered`), so a
`limit` takes the same rows from the canonical Parquet and from every copy of the same version.
The metadata is `load`'s: for a serving copy, schema version 2 with `role` `serving`, the
location's `provider_id` and the `content_sha256` the rows were verified by. A bad `limit`, like
every other bad argument, is refused before anything is read.

**The target and the read-only role.** A provider's copy is reached through
`DATA_PLATFORM_TARGET_<PROVIDER>=tidb:reader`. The argument names a role of connectors' TiDB
settings, and only `reader`, the identity that holds `SELECT` only, is accepted: `tidb:writer`
and `tidb:admin` are `TargetRefused` whatever the client requires (the client reports a
`PolicyRefused`, which stops `preferred` as well), and so is a reader user that is the
environment's writer user; connectors refuse one that is the administrator's. The role's settings
are resolved by connectors' `resolve_tidb(TidbRole.READER, environ=...)` from the client's
environment only, never from a settings file or the catalogue, when the location is about to be
read:

| Variable | Meaning |
|---|---|
| `TIDB_HOST`, `TIDB_PORT` (default 4000), `TIDB_DATABASE` | the server and the database that holds the copies and the ledger |
| `TIDB_READER_USER`, `TIDB_READER_PASSWORD` | the reader identity; never shown |
| `TIDB_SSL_VERIFY_CERT`, `TIDB_SSL_VERIFY_IDENTITY`, `TIDB_CA_PATH` | TLS, verified by default; connectors refuse turning verification off for any host but this machine (`localhost` or a loopback address), and on TiDB Cloud |
| `TIDB_WRITER_USER` | optional; only compared with the reader user, which must differ |

A missing or invalid setting is a `TargetError` naming the variables, never their values; the
client reports it as a `ResolutionError` with nothing requested. A read opens connectors'
`MySQLClient` in **read-only** mode, whose statement guard refuses anything but one read
statement, through connectors' `pymysql_connector` (TLS, connect and read timeouts, a session
statement time limit), and closes it after the read; `least_privilege` is `true` in the
metadata. PyMySQL is the `mysql` extra; connectors import it when a reader first connects, never
at import, and without it the reader's target is a `TargetError` naming the extra.

**What is verified, in order, before anything is returned.**

1. **The ledger entry.** A table that names no base catalogue is `VerificationFailed` before
   anything is read (below). Exactly the entry of the table's `(dataset_id, parquet_sha256)` is
   read with connectors' `MySQLVerifier.accepted`. None is a `ResolutionError`. An entry of
   another table or pin, one whose `content_sha256` is not the table's (the placement
   catalogue's), or one whose `catalog_sha256` is not the table's base catalogue
   (`ServingTable.catalog_sha256`, which `ServingTable.of` sets from the base entry) is
   `VerificationFailed`; no other entry, table or version is ever tried.
2. **Limits.** The table's declared Parquet size and row count are checked against the client's
   limits before the target is opened (A7b); the ledger's row count must then be within
   `MAX_SERVING_ROWS` (`PolicyRefused`) and equal the declared count (`VerificationFailed`).
3. **The type families.** The copy's columns (`MySQLVerifier.column_types` of the ledger's
   table), reduced to connectors' type families, must be those connectors' `PublicationPlan`
   expects for the declared columns (`expected_families`): `VerificationFailed` otherwise.
   Steps 1 to 3 read no row.
4. **The rows.** The physical table is the ledger's, quoted by connectors' `quote_identifier`
   (a name that is not a plain identifier is refused, never sent), and read whole with
   `MySQLVerifier.read_rows` in the declared column order: one `SELECT` of the declared columns
   with no condition, order or limit, the publisher's own read-back, so a correct copy hashes
   exactly as it did when it was accepted. The only conversion is a `BOOLEAN` column's `0` and
   `1` (MySQL's `TINYINT(1)`) to `False` and `True`, which core's `canonical_value` hashes alike;
   any other value is left as read.
5. **The content.** `read_serving` verifies the rows with A7b's `verify_rows` (the declared
   columns in order, the row count, then the content hash) and converts them to the declared
   Arrow types; any difference is `VerificationFailed`, naming the location by its logical names.

Every table the client reads carries its base catalogue's identity, so the ledger's
`catalog_sha256` is always compared. A `ServingTable` built by hand without one (`None`) is
`VerificationFailed` before anything is read, as every serving reader refuses it (A12): the table
names no base catalogue, so the ledger's catalogue cannot be checked.

**Why filters apply after verification.** A subset of a table cannot be verified against the
whole table's hash, so the whole table is read and verified on every read, then projected,
filtered, ordered and limited in Arrow: the statements a read sends are the same with and
without columns, filters and a limit, and no filter value reaches the server. The limits bound
what this costs. Nothing is written: no DDL, no DML, no ledger entry.

**Under the router**, as for every serving copy (A7b): `offline` reads the cache only and never
builds a target or a driver; `canonical` and `local` read the canonical Parquet only; `remote`
reads the copy it names and nothing else; `preferred` moves on to the next location after rows
that do not verify or an error reading the copy, never to another version, and stops at a
`PolicyRefused`.
Errors name the location by its logical names and settings by their names: no host, user,
database, password, statement or value read appears in one, and connectors' `MySQLError`, which
keeps only an error number and a fixed category, is the cause of a server error.

**What it guarantees**, each tested in [`tests/test_relational.py`](tests/test_relational.py)
and Scenario B, against an in-memory MySQL-protocol server ([`tests/support/fake_mysql.py`](tests/support/fake_mysql.py))
into which connectors' own `publish` writes, read back through a PyMySQL stand-in so that
connectors' `resolve_tidb`, `pymysql_connector`, `MySQLClient` and `MySQLVerifier` run
unchanged, with sockets blocked:

- **Reader role only.** `tidb:writer` and `tidb:admin` are refused, directly and through the
  client, with nothing connected; so are other kinds and arguments, a reader user that is the
  writer's or the administrator's, and settings files.
- **Read-only.** The statements that reach the server are exactly the ledger lookup, the column
  types and one `SELECT` of the declared columns, each a read, each in a committed transaction.
- **Ledger first.** An entry for another Parquet pin is never used, an entry of another table is
  refused, and a content hash or row count that differs is refused before any row is read; a
  table that names no base catalogue is refused before anything is read.
- **Types before rows.** A family mismatch, a renamed column or a missing table is
  `VerificationFailed` before any row is read.
- **Verified rows.** One changed cell is `VerificationFailed`; `BOOLEAN`, `DATE`, `TIMESTAMP`,
  `DECIMAL`, null and integer values hash exactly as published, and a `BOOLEAN` column holding
  another integer is not converted.
- **No pushdown.** The statements are identical with and without columns, filters and a limit.
- **The router decides.** `offline` and `canonical` never build the reader; `preferred` moves on
  to the canonical Parquet after a changed cell or a missing ledger entry, `remote` does not.
- **Clean errors.** Missing and invalid settings name their variables; no host, user, database
  or password appears in an error or its cause.
- **No driver at import.** Importing the client registers the reader and imports no driver;
  without PyMySQL the error names the `mysql` extra.

**Scenario B** ([`tests/acceptance/test_scenario_b.py`](tests/acceptance/test_scenario_b.py)):
a synthetic generic Silver table, curated and archived by the lakehouse's own code, is published
with connectors' `publish` (`MySQLSink` as the writer, `MySQLVerifier` as the reader) into the
in-memory server, and a placement catalogue lists it at P1 (canonical Parquet) and P2 (`mysql`,
with a content receipt). Under `remote` and under `preferred`, `load` returns exactly the
canonical Parquet's table and `select` the same rows in their one order, with metadata naming
the serving role, P2 and a verified read, and nothing cached; one changed cell is
`VerificationFailed` (`preferred` then reads P1); a ledger with another content hash is refused
before any row is read; and only read statements reach the server.

**Against a real server.** The workflow
[`relational-integration.yml`](.github/workflows/relational-integration.yml) runs
[`tests/integration/test_mysql_service.py`](tests/integration/test_mysql_service.py) (marked
`mysql_service`, and skipped unless `DATA_PLATFORM_ACCESS_MYSQL_SERVICE=1`, so `pytest -q` stays
offline) against a `mysql:8.4` service container on the runner: it creates a writer identity and
a reader identity that holds `SELECT` only on one database, publishes both example tables with
connectors' writer path, checks that the server refuses the reader a write, and reads each table
under `remote` through `tidb:reader`, verified and equal to the canonical Parquet. TLS is off
only for that container, through connectors' `TIDB_SSL_VERIFY_*` flags, which connectors allow
for this machine only. Its passwords are throwaway literals for the container; it uses no secret
and runs on `pull_request` and `push`, never `pull_request_target`. No hosted TiDB is read here.

### A9: document reads

Verified reads of a table's MongoDB serving copy, the one data-platform-connectors' document
publication writes, and pages of a pinned table's documents. The reader registers itself for
engine `mongodb` and format `documents` and is reached through the router like any serving
copy, so `load` and `stream` read such a copy as rows as well; neither the router nor the
generic read path changed.

| Module | Contents | Extra |
|---|---|---|
| `data_platform_access.documents` | `MongoRowReader` (a `serving.RowReader`) and its factory `mongodb_reader(setting, environ, require_least_privilege)`, registered as `READER`, `ReaderSpec("mongodb", "documents", Capability.DOCUMENT_STORE, mongodb_reader)`; `read_documents(source, location, table, *, max_rows=MAX_SERVING_ROWS) -> (names, rows)` over any `DocumentSource` (connectors' `MongoDocumentStore` is one); `document_contract(dataset_id, columns, keys, *, catalog_sha256, parquet_sha256)` and `entry_contract(entry)`; `Documents` (`client.documents`) with `find`; `DocumentPage`; `require_driver()`; `DEFAULT_LIMIT` (100), `MAX_LIMIT` (1000) | `mongodb` (PyMongo, reached only through connectors' store) |
| `data_platform_access.serving` | A9 lines: `ServingTable.keys` (the base entry's grain), filled by `ServingTable.of`; the ledger's `catalog_sha256` is checked against A10a's `ServingTable.catalog_sha256` | none |
| `data_platform_access.client` | A9 lines: the `DataClient.documents` property, which imports the module on first use | none |

The `mongodb` extra installs PyMongo `>=4.10,<5.0`, connectors' own constraint. Importing the
module imports no driver; building a reader without PyMongo raises a `TargetError` naming
`data-platform-access[mongodb]`, as every serving reader reports a missing driver (A12): the
client reports a location with no usable target, so `preferred` moves on to the next location
and `remote` fails naming the extra.

**Pages of documents.**

```python
page = client.documents.find(
    "example.counts",
    version=placements_sha256,  # or a v1/v2 catalogue identity, read as `load` reads it
    filter={"region": "north"},  # equality on declared columns, after verification
    projection=["count"],  # declared columns kept besides _id
    limit=100,  # 1 to 1000
    policy="remote",
    provider="example-docs",
)
page.value.documents  # tuple of dicts: _id and the fields, in key order
page.value.total  # documents matching the filter, over every page
page.value.next_page_token  # pass back as page_token for the next page, or None
page.metadata  # the read's record, as load's: provider, role, content_sha256, least privilege
```

`find(dataset, *, version, filter=None, projection=None, limit=100, page_token=None,
policy=None, provider=None) -> Retrieved[DocumentPage]`. Under `preferred` and `remote` it reads
through the router as `load` does, which may reach the verified MongoDB serving copy; under
`canonical`, `local` and `offline` it reads the canonical Parquet (`offline` from the cache only,
never building a target). Either way the verified rows become documents through one contract,
connectors' and core's `DocumentContract.to_document`, rebuilt from the base entry's declared
columns and grain without reading the Parquet, and are ordered by key, so a version's documents,
pages and tokens are the same whichever location served them.

**Why filters are applied here.** A subset of a collection cannot be verified against the
table's content hash, so the whole collection is read and verified first; the filter, the page
and the projection are then applied in this process. Nothing of the query is ever sent to the
server: the filter is equality on declared columns only (no operators: a key or field holding
`$` or `.`, an operator mapping or a collection as a value are refused before anything is read,
and an undeclared column before the table is read), and the reads ask MongoDB for the same
operations with or without it. A page token is opaque: an offset bound to a SHA-256 of the
dataset, version, filter and projection, holding no host, collection, provider or credential;
a token of another query, version or dataset is refused before anything is read.

**The target.** `DATA_PLATFORM_TARGET_<PROVIDER>=mongodb:reader` exactly (any other argument,
such as `writer` or a URI, is a `TargetError` naming the setting only). The connection is
connectors' MongoDB settings (`MONGODB_HOST`, `MONGODB_USERNAME`, `MONGODB_PASSWORD`,
`MONGODB_DATABASE`, or a literal `MONGODB_URI` of a local deployment), resolved by connectors'
`resolve_mongodb` from the client's environment when the location is about to be read: no
settings file, no legacy name, nothing from the catalogue. Unusable settings are a
`TargetError` naming them. Connectors' settings have one database user, which publishes as well,
so a reader with a user has `least_privilege` false (none without a user), and
`require_least_privilege` refuses it (`PolicyRefused`), before anything is requested.

**What is verified, in order, before a row is returned.** The mirror of connectors' `verify`
gate, read-only. A table that names no base catalogue (`ServingTable.catalog_sha256` is `None`)
is `VerificationFailed` before anything is read, as every serving reader refuses it (A12): the
ledger's catalogue could not be checked.

1. The ledger (`dpl_publications`) entry of exactly `<dataset>@<parquet sha256>`. None is a
   `ResolutionError`, as for A8 and A10a (since A12; it was `VerificationFailed`): the copy
   cannot be located, and no other entry, collection or version is read. Its
   `content_sha256` must be the table's (the placement's); its `catalog_sha256`, `dataset_id`,
   `parquet_sha256` and document count, when recorded, the base catalogue's and the table's;
   and it must name a collection a publication writes. The collection is taken from the ledger,
   never from the catalogue.
2. The collection's validator (or, for a store that enforces the contract itself, the recorded
   contract) must equal the contract's `$jsonSchema`.
3. The collection's count must be within `MAX_SERVING_ROWS` (`PolicyRefused`) and equal the
   declared row count.
4. Only then are the documents read, one more than counted asked for and refused; each becomes a
   row through `DocumentContract.to_row` (an extra or missing field, or an `_id` that is not its
   key, is refused), and `read_serving` verifies the rows whole against `content_sha256`.

A difference is `VerificationFailed` (steps 1 to 3 before any document is read), naming the
location by its logical names only, so `preferred` moves on to the next location and `remote`
tries nothing else; no ledger entry for the pin is a `ResolutionError` (the copy cannot be
located), which `preferred` moves on from in the same way, and an error of the store is a
`ResolutionError` naming only its type. No host,
user, database, collection, URI or query string appears in an error. The reader never writes,
creates or drops anything.

**What it guarantees**, each tested in [`tests/test_documents.py`](tests/test_documents.py) and
the Scenario C acceptance test
[`tests/acceptance/test_scenario_c.py`](tests/acceptance/test_scenario_c.py), where connectors'
own `publish` writes every table of an example base into a recording in-memory server
([`tests/support/fake_mongo.py`](tests/support/fake_mongo.py)) and sockets are blocked:

- **One set of documents.** Pages, tokens and documents under `remote` and `preferred` equal
  those of the canonical Parquet under `canonical` and `offline`; `load` of the serving copy
  equals the canonical read; dates, timestamps, booleans and NULLs read back as published.
- **Refused copies.** One changed document, another validator, an extra document and a ledger
  that records other content are each `VerificationFailed` under `remote` (the last three before
  any document is read), and `preferred` reads the canonical Parquet instead. A ledger whose
  only entry is another pin's is a `ResolutionError` under `remote`, with only the pin's entry
  asked for, and `preferred` reads the canonical Parquet instead.
- **Read-only, whole and unfiltered.** The server records only reads; the recorded operations are
  identical with and without a filter or projection; `$` keys and projections, bad limits and
  foreign tokens are refused before any read.
- **Targets.** Only `mongodb:reader`; settings from the environment only; least privilege;
  `offline` never builds a target and `canonical` never reads the serving copy; without PyMongo
  the extra is named.
- **A real server.** CI's `mongodb` job starts a `mongo:7` service container, publishes with
  connectors' store over PyMongo and reads under `remote`
  ([`tests/integration/test_mongodb_service.py`](tests/integration/test_mongodb_service.py), marked
  `mongodb_service` and skipped elsewhere): only read commands are sent, and a changed document is
  refused. It uses no secret and no hosted deployment.

### A10a: analytical reads

Verified reads of a table's analytical serving copy: a DuckDB table, in a local database file or
in MotherDuck, as data-platform-connectors' MotherDuck publication writes it
(`analytical.motherduck.publication.publish`: the content-addressed table
`<table>__<parquet sha256[:12]>`, reconciled in a separate session, then accepted in the
provider's ledger `dpl_publications`, which records the dataset ID, the Parquet SHA-256, the
catalogue identity, the canonical content hash, the table name and the row count). The module
registers the `RowReader` of `duckdb`/`table` locations with A7's `register_reader` when it is
imported, and nothing else: there is no new client verb. The client reaches it through `load` and
`stream` under `remote` (with `provider=`) and `preferred`, as A7b reads any serving copy of rows,
and A10b's `analytics.query` reaches it through `load`.

| Module | Contents | Extra |
|---|---|---|
| `data_platform_access.analytical` | `READER`, the `ReaderSpec` of `duckdb`/`table` locations (capability `columnar-analytics`), registered on import; its factory `analytical_reader(setting, environ, require_least_privilege) -> AnalyticalReader`; `AnalyticalReader` (`provider_id`, `kind`, `least_privilege`, `read_rows(setting, location, table)`, `engine()`, a new read-only session, and `describe()`); `declared_types(columns)`; `ENGINE`, `FORMAT`, `DUCKDB_KIND`, `MOTHERDUCK_KIND`, `MOTHERDUCK_ROLE`, `LOCAL_SCHEMA`, `EXTRA` | `duckdb` |
| `data_platform_access.serving` | A10a lines: `ServingTable.catalog_sha256`, the base catalogue's identity, set by `ServingTable.of`, which the ledger's must equal | none |

```python
import data_platform_access.analytical  # installs the reader of duckdb/table locations
from data_platform_access.client import DataClient

# The research machine's targets, in its environment:
#   DATA_PLATFORM_TARGETS=example-a,example-b
#   DATA_PLATFORM_TARGET_EXAMPLE_A=local:/data/example-a
#   DATA_PLATFORM_TARGET_EXAMPLE_B=duckdb:/data/example-b/example_db.duckdb
# or, for MotherDuck, DATA_PLATFORM_TARGET_EXAMPLE_B=motherduck:reader and connectors'
# MOTHERDUCK_DATABASE, MOTHERDUCK_SCHEMA and MOTHERDUCK_TOKEN.
client = DataClient.from_env()
pinned = "<the placement catalogue's full SHA-256>"
result = client.load("example.counts", version=pinned, policy="remote", provider="example-b")
(record,) = result.records  # schema_version 2, provider_id example-b, role serving
```

**Targets.** Two kinds, from `DATA_PLATFORM_TARGET_<PROVIDER>` only, never from the catalogue:

| Target | Opens |
|---|---|
| `duckdb:<path>` | a local DuckDB database file, given by an absolute path; it must exist and is never created. Opened **read-only** with connectors' `local_connector(path, read_only=True)`, which also turns extension auto-loading, auto-installing and community extensions off and locks the configuration. The ledger and tables are read in the file's own database (`current_database()`) and schema `main`. No credential: `least_privilege` is `None` |
| `motherduck:reader` | MotherDuck, with connectors' settings resolved from the environment (`MOTHERDUCK_DATABASE`, `MOTHERDUCK_SCHEMA`, `MOTHERDUCK_TOKEN`; no settings file), connected with connectors' `motherduck_connector` under its `remote` policy: SaaS mode (`md:<database>?saas_mode=true`), the most restrictive mode connectors documents, in which MotherDuck refuses local file and extension access; the token travels only in the connection's `config`. Any other argument (`writer`, `admin`, ...) is refused. Connectors documents no read-only MotherDuck token, so `least_privilege` is `False`, and a client with `require_least_privilege` refuses the target (`PolicyRefused`) |

A target is resolved, and the reader built, only when the location is about to be read; nothing
is opened until then, and every read opens a new session and closes it, whether it succeeded or
not. A missing or relative file, an unknown kind, missing or invalid MotherDuck settings and a
missing DuckDB (the `duckdb` extra; MotherDuck needs no other package) are `TargetError`s naming
the provider and the variables, never a path, database, token or URI; under the client they are
`ResolutionError`s.

**What is verified.** A table that names no base catalogue (`ServingTable.catalog_sha256` is
`None`) is `VerificationFailed` before any session is opened, as every serving reader refuses it
(A12; it was refused after the ledger lookup): the ledger's catalogue could not be checked.
Every other read, of either kind, runs in one read-only session (connectors' `AnalyticalEngine`
with `read_only=True`: exactly one `SELECT` per call, by DuckDB's own parser; `execute` and
transactions refused), in this order:

1. **The exact ledger entry.** A parameterised `SELECT` over connectors' `LEDGER` (quoted with
   connectors' `quote`) for exactly the pinned table's dataset ID and Parquet SHA-256. No entry
   is a `ResolutionError`, two entries for the pin are `VerificationFailed`, and no other entry
   is ever used.
2. **The entry.** Its `content_sha256` must be the placement's, its `catalog_sha256` the base
   catalogue's identity and its row count the declared one; otherwise `VerificationFailed`, before
   the table is touched. The physical table name is the ledger's, never the catalogue's, and is
   always a quoted identifier.
3. **The columns.** The table's columns and types (`information_schema`, as connectors'
   `reconcile` reads them) must be those a publication of the declared columns creates
   (`declared_types`, connectors' `TablePlan.columns`): a missing, extra, renamed, reordered or
   retyped column is `VerificationFailed` before any row is read, naming only declared columns.
4. **The limits.** The ledger's row count and the declared size against `MAX_SERVING_ROWS` and
   `MAX_SERVING_BYTES` (`PolicyRefused`), then the table's `count(*)` against the ledger's
   (`VerificationFailed`), before any row is read.
5. **The rows.** Every row, in the declared column order, as `reconcile` reads them back
   (`AnalyticalEngine.query`), so a correct copy hashes exactly as the publication did. A7b's
   `read_serving` then verifies them whole with `verify_rows` (declared columns, row count,
   content hash) before anything is returned; filters and projections apply only after that,
   on the Arrow table, and never reach SQL.

Nothing is written: no ledger entry, no table, no `ATTACH` beyond connectors' own connector, and
a local file's bytes do not change.

**Why `latest_accepted` is not used.** Connectors' `latest_accepted(engine, database, schema,
dataset_id)` returns the dataset's *newest* accepted table, which is what research code that
names only a dataset wants. Access never picks: a placement pins one Parquet SHA-256 under one
catalogue identity, and its receipt verified that table's content. The newest entry may be
another version of the dataset, so the reader reads only the entry for exactly the pinned
`(dataset_id, parquet_sha256)`, and without it fails rather than read another. Connectors'
`accepted` is exact but returns no catalogue identity, which the ledger records and the reader
checks, so the reader runs its own parameterised `SELECT`.

The errors the reader raises itself (no ledger entry, a ledger entry, columns or count that
differ, the limits) name the location by its logical names and no policy, since a `RowReader` is
given none; those of `read_serving` (the rows' verification) and of the router name the policy as
well.

**What it guarantees**, each tested in [`tests/test_analytical.py`](tests/test_analytical.py) and
[`tests/acceptance/test_scenario_d.py`](tests/acceptance/test_scenario_d.py), with sockets
blocked and copies published by connectors' own code:

- **Exact entry, never the newest.** With two versions of a dataset accepted in one file, each
  pin reads its own table, and the newest table is never read for the older pin; without the
  pinned entry nothing is read.
- **Refused before reading.** A ledger content hash, catalogue or row count that differs, two
  entries for one pin, a column that is missing, extra, renamed or of another type, a declared
  type no publication maps, the limits, and a table whose row count differs from its ledger's.
  A table that names no base catalogue is refused with no connection and no statement.
- **Verified rows.** One changed cell is `VerificationFailed` under `remote`; `preferred` moves on
  to the canonical location.
- **Read-only.** A write through the reader's connection fails (DuckDB opened the file
  read-only), its guard refuses every statement but one `SELECT`, every statement run is a single
  `SELECT`, the file's bytes do not change, the session is closed after every read, failed or
  not, and the connection cannot load or install an extension (only DuckDB's built-in extensions
  are loaded).
- **Targets.** `motherduck:<anything but reader>`, missing DuckDB (naming the extra), missing or
  relative files, unknown kinds and missing or invalid MotherDuck settings are refused, naming
  variables only; MotherDuck is refused when least privilege is required.
- **MotherDuck without MotherDuck.** `duckdb.connect` of an `md:` URI is replaced by a local
  stand-in: connectors' connector asks for `md:<database>?saas_mode=true` with the token only in
  its `config`, the read verifies, and no token or database appears in an error, `describe`,
  `repr` or the metadata. No hosted MotherDuck read is part of this package's tests.

**Scenario D** ([`tests/acceptance/test_scenario_d.py`](tests/acceptance/test_scenario_d.py)): a
publisher archives a generic Silver base and publishes each table with connectors' own
`TablePlan.build` and `publish` into a local DuckDB file, as it would into MotherDuck; a placement
catalogue lists P1 (canonical Parquet) and P2 (the DuckDB copy, with a content receipt), and P2's
target is `duckdb:<path>`. Under `remote` and `preferred` the client returns exactly the canonical
read, with version 2 metadata naming P2 as a serving copy; one changed cell, a dropped column and a
ledger content mismatch are each `VerificationFailed` under `remote` (the last two before any row
is read), and `preferred` moves on to P1; the reader's connection is read-only and loads no
extension.

### A10b: federated queries

One `SELECT` over pinned datasets, in a locked-down local DuckDB
([ADR 0007](https://github.com/DiogoRibeiro7/data-platform-lab/blob/main/docs/architecture/adr/0007-federated-query-sandbox.md),
phase 1), and the `local` policy. `client.analytics.query` reads every dataset it names through
the client, exactly as `load` reads it (verified, from the cache or the location the policy
allows, a serving copy of rows included), registers each as an Arrow table under its alias, and
runs the statement in a fresh in-memory DuckDB connection whose external access is off and whose
configuration is locked. Nothing is pushed down to a remote engine (phase 2), and `hybrid` stays
refused.

| Module | Contents | Extra |
|---|---|---|
| `data_platform_access.analytics` | `Analytics` (as `client.analytics`), with `query(sql, *, datasets, limits=QueryLimits(), policy=None) -> Retrieved[pa.Table]` and `client`; `DatasetRef(dataset, version, columns=(), provider=None)` (frozen; `key`); `QueryLimits` (frozen, keyword-only) and `DEFAULT_LIMITS`; `ALIAS`, `LOCKED_DOWN`, `QUERY_NODES`, `TABLE_FUNCTIONS`, `REFUSED_FUNCTIONS`, `EXTRA` | `duckdb` |
| `data_platform_access.errors` | A10b lines: `QueryRefused` (an `AccessError`), with `limit`, the `QueryLimits` field exceeded, or `None` when a rule refused the statement | none |
| `data_platform_access.policy` | A10b lines: `local` in `SUPPORTED_POLICIES` and `ROUTED_POLICIES`; `CANONICAL_READS` (`canonical`, `local`) | none |
| `data_platform_access.client` | A10b lines: `DataClient.analytics`; every read under `local` is the read under `canonical` | none |
| `data_platform_access.router`, `raw`, `cache`, `serving` | A10b lines: `local` reads the canonical location (or the selected raw transport) as `canonical` does, and never a serving copy | none |

#### Federated queries

```python
from data_platform_access.analytics import DatasetRef, QueryLimits
from data_platform_access.client import DataClient

client = DataClient.from_env(policy="local")
version = "<the catalogue's full SHA-256>"
result = client.analytics.query(
    """
    SELECT a.area_code, a.pay_year,
           a.weekly_pay_gbp - g.median_area_weekly_pay_gbp AS above_median_gbp
    FROM authorities AS a
    JOIN geography AS g ON g.pay_year = a.pay_year AND g.geography = 'Local Authority District'
    """,
    datasets={
        "authorities": DatasetRef("ons-pay.local_authority_yoy", version),
        "geography": DatasetRef(
            "ons-pay.geography_year",
            version,
            columns=("geography", "pay_year", "median_area_weekly_pay_gbp"),
        ),
    },
    limits=QueryLimits(max_result_rows=10_000, timeout_seconds=10),
)
result.value  # a pyarrow.Table
result.records  # the RetrievalMetadata of each alias's input, in the order of `datasets`
```

Each alias is a lowercase SQL identifier (`[a-z_][a-z0-9_]{0,62}`), registered with DuckDB's
`register` and never interpolated into SQL; quote it in the SQL when it is a keyword. A
`DatasetRef` is what `load` takes: the dataset, its version (a full SHA-256, of a v1, v2 or
placement catalogue), the columns to project (all when empty) and, under `remote` only, the
provider of the one location to read. The steps, in order:

1. The arguments, then the policy: `hybrid` is `PolicyNotSupported` before anything is opened.
   Without the `duckdb` extra, `dataexcept.DependencyError` names it, and nothing is read.
2. A fresh in-memory DuckDB, opened with the lock-down below, and its configuration locked at
   once. The settings are read back; a connection that is not locked down is refused.
3. **The statement check**, before any dataset is read: exactly one statement of type `SELECT`
   (a `WITH` is one), by DuckDB's own parser (connectors' `AnalyticalEngine.statement_types`),
   then its parse tree (DuckDB's `json_serialize_sql`; one it cannot serialise is refused):
   only `SELECT` query nodes, set operations and (recursive) CTEs; no relation but the query's
   aliases and its own CTEs, unqualified, and no CTE named like a relation of DuckDB's
   catalogue; no table function but `range`, `generate_series`, `unnest`, `json_each` and
   `json_tree`; no `current_setting` or `getenv`.
4. **The inputs' limits from the pins**, before any table is fetched: every input's catalogue
   entry is read verified, as `load` reads it, and the declared rows and Parquet sizes, summed,
   are checked against `max_input_rows` and `max_input_bytes`. Unknown columns are refused here.
5. **The reads**: one `load` per distinct `(dataset, version, provider)`, under the query's
   policy, with the union of the columns its aliases need. A dataset named by several aliases is
   fetched once, and each alias sees only its own columns. The tables read are checked against
   the same limits again (rows, and Arrow bytes).
6. **Registration** of each table under its alias, read back by its quoted name.
7. **Execution** with a wall-time limit (a timer interrupts the connection), streaming at most
   `max_result_rows + 1` rows: more is refused, never truncated.
8. The connection is closed, and its temporary directory removed, whatever happened.

**The lock-down.** Every connection is opened with these settings, before anything is registered
or any of the caller's SQL reaches it, then `SET lock_configuration = true`:

| Setting | Value |
|---|---|
| `enable_external_access` | `false`: no file, URL, database or extension is opened |
| `autoinstall_known_extensions`, `autoload_known_extensions` | `false` |
| `allow_community_extensions`, `allow_unsigned_extensions` | `false` |
| `allow_persistent_secrets` | `false` (`duckdb_secrets()` is empty) |
| `python_enable_replacements` | `false`: no Python variable is read as a table |
| `memory_limit`, `threads`, `max_temp_directory_size` | from `QueryLimits` |
| `temp_directory` | empty (no spilling) unless `max_temp_bytes` allows it: then a private directory made for the query (`tempfile.mkdtemp`) and removed after it |

The lock-down is the boundary: with external access off DuckDB refuses every file, URL, glob,
`ATTACH` of a file, `COPY`, `EXPORT`, `IMPORT`, `INSTALL` and `LOAD` of an extension that is
not built in, whether or not the statement check saw it coming, and with the configuration locked
no `SET`, `RESET` or `PRAGMA` can change a setting back. Both are tested on their own, without
the statement check.

**Limits** (`QueryLimits`, frozen; exceeding one raises `QueryRefused` with `limit` set):

| Limit | Default | Checked |
|---|---|---|
| `max_input_rows` | 2,000,000 | every input together: the pins before any fetch, then the tables read |
| `max_input_bytes` | 256 MiB | every input together: the pinned Parquet sizes before any fetch, then the Arrow tables |
| `max_result_rows` | 100,000 | at most one more row is fetched; over the limit nothing is returned |
| `memory_limit` | 256 MiB | DuckDB's `memory_limit` |
| `threads` | 2 | DuckDB's `threads` |
| `max_temp_bytes` | 0 (no temporary disk) | DuckDB's `max_temp_directory_size` |
| `timeout_seconds` | 30 | the statement's wall time |

**Policies.** `local` reads exactly as `canonical`: the cache, then the one canonical location
(the archive, a placement catalogue's canonical location, or for raw files the selected
transport), opened only on a miss, and nothing after a failure. Its records name `local` as
their policy. Every client read takes it (`load`, `stream`, discovery, partitions, raw files,
A8's `relational.select` and A9's `documents.find`), and `client.analytics.query` reads under
it before running the query locally.
`offline`, `canonical`, `preferred` and `remote` work in a query exactly as they do for `load`
(so `preferred` and `remote` may read a serving copy of rows through its registered
`RowReader`). `hybrid`, several named locations in one query, needs explicit authorisation and
is phase 2: it is `PolicyNotSupported` everywhere, never replaced. `verify_placements` runs under
`offline`, `canonical` and, since A12, `local`, which proves the same canonical Parquet as
`canonical`.

**What is refused**, each with `QueryRefused` before any dataset is read or the statement runs,
and a message that names the rule or the statement's type, never the SQL text, a path, a host or
a value:

- more than one statement, or none;
- `INSERT`, `UPDATE`, `DELETE`, `CREATE` (tables, views, macros, secrets), `DROP`, `ALTER`,
  `COPY`, `EXPORT`, `IMPORT`, `ATTACH` (`':memory:'` included), `DETACH`, `USE`, `INSTALL`,
  `LOAD`, `SET`, `RESET`, `PRAGMA`, `CALL`, `CHECKPOINT`, `VACUUM`, `EXPLAIN`, `PREPARE`,
  transactions, `PIVOT` statements and `UPDATE EXTENSIONS`; `SET` inside a CTE (a parser error)
  and `INSERT`, `UPDATE` or `DELETE` inside a CTE;
- reading a file or URL: `read_csv`, `read_parquet`, `read_json`, `read_text`, `read_blob`,
  `glob`, a quoted path (`'file.parquet'`, a replacement scan), `https://` and `s3://` paths,
  in a CTE or a subquery as well;
- `current_setting(...)` and `getenv(...)`; `duckdb_settings()`, `duckdb_secrets()`,
  `duckdb_extensions()`, `pg_settings` and every other relation of DuckDB's catalogue
  (`information_schema`, `pg_catalog`, `duckdb_*` views), a CTE that takes one of their names
  (which DuckDB would otherwise resolve to the catalogue from a CTE defined before it), and any
  qualified name;
- `SHOW`, `DESCRIBE`, `SUMMARIZE`, and table functions such as `query`, `query_table`,
  `histogram`, `arrow_scan` and `checkpoint`;
- a recursive CTE past `timeout_seconds`, a cross join past `max_result_rows`, and memory or
  temporary disk past their limits (the `limit` named).

What the settings expose, and why it is refused rather than neutralised: under the lock-down
`current_setting`, `duckdb_settings()`, `pg_settings` and `SHOW` still show `secret_directory`
(under the user's home directory), `allowed_paths` (the working directory, which DuckDB fills in
itself) and the time zone, none of which a startup option can blank. `duckdb_secrets()` is empty
(no persistent secrets, and `CREATE SECRET` is refused), and `getenv` does not exist in DuckDB's
Python build; both are refused anyway. An error DuckDB raises while the statement runs is named
by its category and class only (connectors' `sanitise`), never its message, which may quote the
SQL or a path.

#### ADR 0007 status

ADR 0007's open assumption, that a registered Arrow table stays queryable after
`enable_external_access=false` and `lock_configuration=true`, **holds** on DuckDB 2.0.1 (the
version this package locks): verified by
`tests/test_analytics.py::test_adr_0007_a_registered_arrow_table_stays_queryable_under_the_lock_down`,
and from the installed wheel with the `duckdb` extra on every CI run. The ADR lives in the lab and
is not edited here.

**What it guarantees**, each tested in [`tests/test_analytics.py`](tests/test_analytics.py),
[`tests/test_local_policy.py`](tests/test_local_policy.py) and
[`tests/acceptance/test_scenario_f.py`](tests/acceptance/test_scenario_f.py), with sockets
blocked:

- **Lock-down first.** A recording stand-in for the `duckdb` module shows the connection opened
  with every setting above, the lock as the first statement, the settings read back, the
  statement checked, and only then any table registered or the statement run.
- **The lock-down alone** refuses files, URLs, `ATTACH`, `COPY`, `EXPORT`, `IMPORT`,
  `INSTALL` and `LOAD` (a sentinel file's access time unchanged, no file written), and no
  setting can be changed back.
- **Check before anything.** Every refused statement above reads no archive object, registers
  nothing, runs nothing and closes the connection; every relation of DuckDB's catalogue and every
  table function or table macro but the allowed ones is refused.
- **Limits before any fetch.** Over `max_input_rows` or `max_input_bytes` only the catalogue is
  read; a table that holds more than its pin declares is refused before it is registered.
- **No double fetch.** Aliases of one dataset share one `load` and one archive read.
- **Closed on failure.** After a refused statement, an input limit, a missing table, a binder
  error, the result limit and a timeout, the connection is closed.
- **`hybrid` is never replaced**, and nothing is opened or read for it.
- **`local` is `canonical`.** The same archive objects in the same order, equal values, records
  that differ in their policy only, for every client read (A8's and A9's included), partitions,
  raw files and the router.

**Scenario F** (offline part, [`tests/acceptance/test_scenario_f.py`](tests/acceptance/test_scenario_f.py)):
under `local`, the curated fixture archive's local-authority pay is joined with the median pay of
its geography for the same year; the rows and each input's record (in alias order) are the
expected ones, and the second run reads both inputs from the cache. Under `preferred` a table read
from a serving copy of rows (A7b's fake `RowReader` at P2) is joined with one read from its
canonical Parquet at P1, with version 2 metadata for the first; under `remote` each input names
its provider. The network guard is active and blocks nothing. The hosted pair (R2 and Neon) is a
later, authorised run.

## Installation

Releases are annotated Git tags `vX.Y.Z` on `main`; there is no PyPI release
([ADR 0002](https://github.com/DiogoRibeiro7/data-platform-lab/blob/main/docs/architecture/adr/0002-package-distribution.md)).
Depend on a tag, and your lockfile records the resolved commit. The package depends on the other
platform packages by Git tag as well, so installing it needs Git and access to GitHub, and a
project that also depends on one of them must pin the same tag.

Poetry:

```toml
[tool.poetry.dependencies]
data-platform-access = { git = "https://github.com/DiogoRibeiro7/data-platform-access.git", tag = "v0.5.0" }
# or, with extras (pandas, polars, mysql, mongodb, duckdb; see Extras above):
# data-platform-access = { git = "https://github.com/DiogoRibeiro7/data-platform-access.git", tag = "v0.5.0", extras = ["pandas"] }
```

pip:

```sh
pip install "data-platform-access @ git+https://github.com/DiogoRibeiro7/data-platform-access.git@v0.5.0"
pip install "data-platform-access[pandas,polars] @ git+https://github.com/DiogoRibeiro7/data-platform-access.git@v0.5.0"
```

Python 3.11 to 3.14.

## Development

```sh
poetry sync --all-extras
poetry run ruff check .
poetry run ruff format --check .
poetry run mypy src tests
poetry run pytest -q
```

Every test but two needs no credentials, network access or running service. The two
integration tests in `tests/integration` need a service, MongoDB 7 (`test_mongodb_service.py`)
or MySQL 8.4 (`test_mysql_service.py`), and are skipped without it. They run only in CI,
against service containers on the runner, with no secret and no network beyond the runner:
MongoDB is reached by a literal local URI without a user, and MySQL by a writer identity and a
`SELECT`-only reader identity with throwaway passwords that the job creates in its own
container.

CI runs the checks on Python 3.11 to 3.14 on Linux and on Windows at both ends of that range,
builds the wheel and sdist, and imports every module from the wheel in a clean environment, once
without extras and once with each of `pandas`, `polars` and `duckdb`. Its `mongodb` job runs the
MongoDB test against a `mongo:7` service container. The `Relational integration` workflow
([`.github/workflows/relational-integration.yml`](.github/workflows/relational-integration.yml),
on pull requests and pushes to `main`) runs the MySQL test, Scenario B, against a `mysql:8.4`
service container. Neither uses a secret. A gitleaks scan checks every change for secrets.

## Licence

[PolyForm Noncommercial License 1.0.0](LICENSE), since 2026-12-10. Any noncommercial use is
permitted, including personal research and use by educational, public research and government
institutions. Commercial use needs a separate licence from the copyright holder
([DiogoRibeiro7](https://github.com/DiogoRibeiro7)).

Releases up to and including `v0.3.0` were published under the MIT License, carried over from
`data-platform-lab`, and remain available under it.
