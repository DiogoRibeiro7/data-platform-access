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
archive, or for raw files the transport the caller selected. No policy contacts an original
source provider or switches to another location after a failure. There is no silent version
substitution either: a version is a full SHA-256 identity, never "latest", a pin that disagrees
with its catalogue fails, and another version is never tried. Offline reads come from a verified
cache: entries are content-addressed, re-hashed when read and written atomically, and a corrupt
entry fails the read instead of being fetched again.

Parts of the code are being extracted from
[`data-platform-lab`](https://github.com/DiogoRibeiro7/data-platform-lab) without its Git history,
one pull request per area ([below](#modules)); [PROVENANCE.md](PROVENANCE.md) lists the source
commit, the original path of every file and what changed. The cache, the policies, results
and errors (A1), the registry transport (A2), the contracts (A3) and the raw-file facade (A5)
are here; the subsections still marked "Planned" have not arrived. Its design and the migration
it belongs to are described in the
[data-platform-lab architecture records](https://github.com/DiogoRibeiro7/data-platform-lab/tree/main/docs/architecture),
the retrieval policies and the cache in
[ADR 0006](https://github.com/DiogoRibeiro7/data-platform-lab/blob/main/docs/architecture/adr/0006-retrieval-policies-and-cache.md).

## Import direction

| Package | May import |
|---|---|
| `data-platform-core` | the Python standard library only |
| `data-platform-connectors` | core and DataExcept; each driver only in its own modules, as an optional extra |
| `data-platform-lakehouse` | core, connectors |
| `data-platform-access` (this) | core, connectors, lakehouse, DataExcept and pyarrow; pandas and polars only in their own modules, as optional extras |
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

The lakehouse is a dependency since A3, pinned by the full SHA of a commit on its `main` branch
(`b2eb75aea6f9e608ccf47caceb38fbce2d0ae54c`) until it has a release tag, without any of its
extras. That commit requires the same core and connectors tags as this package, which
[`tests/test_package.py`](tests/test_package.py) checks.

## Extras

| Extra | Installs | Used for |
|---|---|---|
| (none) | `data-platform-core` v0.2.0, `data-platform-connectors` v0.1.0 with its `s3` extra (boto3), `data-platform-lakehouse` at a pinned commit (no extra), `DataExcept` 1.2.0, `pyarrow` >=17.0.0 (locked at 26.0.1) | every module imports; results as Arrow tables, record batches, Python records or files |
| `pandas` | `pandas` >=2.2,<4.0 | results as pandas DataFrames |
| `polars` | `polars` >=1.0,<3.0 | results as polars DataFrames |

Both extras are declared now so that the pull requests below add modules without changing the
dependencies. Each module's extra is listed with its module.

## Modules

Each area arrives in its own pull request, and each pull request fills in its own subsection
here. A subsection marked "Planned" has not arrived yet; its module names are the plan's, and
its pull request may refine them.

### A1: cache, policy, result and errors

The retrieval policies, the verified cache, the metadata every result carries, and the errors.
There is no network code here: a cache miss is read through a `Fetcher` the caller supplies,
which the client and the raw facade will build.

| Module | Contents | Extra |
|---|---|---|
| `data_platform_access.policy` | `Policy`, with the six names of ADR 0006 (`offline`, `canonical`, `local`, `preferred`, `remote`, `hybrid`); `parse_policy` accepts the exact names only, and `require_supported` passes `offline` and `canonical` and refuses the other four with `PolicyNotSupported`, never lowering them to another policy | none |
| `data_platform_access.cache` | `CacheConfig` (the two directories, the limits, `from_env`) and `Cache`: `lookup` and `store` (the primitives), `resolve` (the cache, then one `Fetcher` under the policy), `usage`, `verify`, `invalidate` and `stats` (hits, misses, bytes fetched) | none |
| `data_platform_access.result` | `Retrieved[T]` and `RetrievalMetadata` (schema version 1): the resolved version, provider, role, transport and policy of every result, whether it came from the cache, and that it was verified; `describe()` gives JSON, frozen in `tests/golden/retrieval-metadata-v1.json` | none |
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

Planned.

| Module | Contents | Extra |
|---|---|---|
| `data_platform_access.client` | `DataClient`: discovery (`list`, `search`, `versions`, `describe`) and retrieval (`load`, `stream`) of pinned versions | none |
| `data_platform_access.outputs` | Arrow results converted to the requested output | `pandas`, `polars` |

### A5: raw facade

Raw registry files by SHA-256, and the materialisation of pinned raw contracts into a research
workspace, through the verified cache and one transport the caller selects. It works on its
own, without a client.

| Module | Contents | Extra |
|---|---|---|
| `data_platform_access.raw` | `RawFiles(cache, *, transport=None, policy=Policy.CANONICAL)`, with `resolve(sha256, size_bytes, *, policy=None) -> Retrieved[Path]` and `materialise(contracts, workspace, *, policy=None) -> Retrieved[dict[str, object]]`; `RawTransportFactory`, made by `RawTransportFactory.registry(...)` (the public registry) or `RawTransportFactory.mirror(...)` (the private raw mirror) | none |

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

**Scenario J** ([`tests/acceptance/test_scenario_j.py`](tests/acceptance/test_scenario_j.py)):
a synthetic research project materialised through access instead of a checkout of the lab, with
the network guard allowing nothing: every object downloaded once from an injected registry
opener; a fresh workspace served by the cache with no transport built; `offline` from the cache
alone; `NotInCache` from an empty cache; a tampered or wrong-length file failing, never cached,
with nothing published or retried; and every URL in A2's `STRICTER` list refused before any
request.
It also runs A2's frozen Medium-Blog materialisations, which download the same files here. No
Medium-Blog code, workflow or data is used.

### A6: partitions

Planned: selected partitions of a partitioned table, with the partition-set and shard identities
verified.

### A7: placements, targets and router

Planned.

| Module | Contents | Extra |
|---|---|---|
| `data_platform_access.placements` | the locations of each accepted version, each with its publication receipt | none |
| `data_platform_access.targets` | provider settings for each location, from the environment | none |
| `data_platform_access.router` | the choice of location under a policy | none |

## Installation

Releases are annotated Git tags `vX.Y.Z` on `main`; there is no PyPI release
([ADR 0002](https://github.com/DiogoRibeiro7/data-platform-lab/blob/main/docs/architecture/adr/0002-package-distribution.md)).
No version is tagged yet. Depend on a tag once there is one, and your lockfile records the
resolved commit. The package depends on the other platform packages by Git tag as well, so
installing it needs Git and access to GitHub, and a project that also depends on one of them must
pin the same tag.

Poetry:

```toml
[tool.poetry.dependencies]
data-platform-access = { git = "https://github.com/DiogoRibeiro7/data-platform-access.git", tag = "v0.1.0" }
# or, with output libraries as extras (pandas, polars):
# data-platform-access = { git = "https://github.com/DiogoRibeiro7/data-platform-access.git", tag = "v0.1.0", extras = ["pandas"] }
```

pip:

```sh
pip install "data-platform-access @ git+https://github.com/DiogoRibeiro7/data-platform-access.git@v0.1.0"
pip install "data-platform-access[pandas,polars] @ git+https://github.com/DiogoRibeiro7/data-platform-access.git@v0.1.0"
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

No test needs credentials, network access or a running service. CI runs the checks on Python
3.11 to 3.14 on Linux and on Windows at both ends of that range, builds the wheel and sdist, and
imports every module from the wheel in a clean environment, once without extras and once with
each of `pandas` and `polars`. A gitleaks scan checks every change for secrets.

## Licence

MIT, carried over with its copyright notice from `data-platform-lab`; see [LICENSE](LICENSE).
