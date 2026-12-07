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
commit, the original path of every file and what changed. This is the scaffold: packaging, CI
and the dependency rules, with no module yet. Its design and the migration it belongs to are
described in the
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

The lakehouse is not a dependency yet. The first pull request that needs it adds it, pinned by
commit SHA until the lakehouse has a release tag, and with the same core and connectors tags.

## Extras

| Extra | Installs | Used for |
|---|---|---|
| (none) | `data-platform-core` v0.2.0, `data-platform-connectors` v0.1.0 with its `s3` extra (boto3), `DataExcept` 1.2.0, `pyarrow` >=17.0.0 (locked at 26.0.1) | every module imports; results as Arrow tables, record batches, Python records or files |
| `pandas` | `pandas` >=2.2,<4.0 | results as pandas DataFrames |
| `polars` | `polars` >=1.0,<3.0 | results as polars DataFrames |

Both extras are declared now so that the pull requests below add modules without changing the
dependencies. Each module's extra is listed with its module.

## Modules

Each area arrives in its own pull request, and each pull request fills in its own subsection
here. Nothing has arrived yet; the module names are the plan's and the pull request may refine
them.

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

Planned.

| Module | Contents | Extra |
|---|---|---|
| `data_platform_access.contracts.article` | the article-data contract (`article-data-v1`) and its JSON schema | none |
| `data_platform_access.contracts.raw` | the raw source-file contract of the public registry | none |

### A4: client

Planned.

| Module | Contents | Extra |
|---|---|---|
| `data_platform_access.client` | `DataClient`: discovery (`list`, `search`, `versions`, `describe`) and retrieval (`load`, `stream`) of pinned versions | none |
| `data_platform_access.outputs` | Arrow results converted to the requested output | `pandas`, `polars` |

### A5: raw facade

Planned: raw files by SHA-256 and the materialisation of pinned raw contracts into a workspace.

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
