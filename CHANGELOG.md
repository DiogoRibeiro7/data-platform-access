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

<!-- A3 contracts: contracts.article, contracts.raw, the article-data-v1 schema -->

<!-- A4 client: client, outputs -->

<!-- A5 raw facade -->

<!-- A6 partitions -->

<!-- A7 placements, targets and router: placements, targets, router -->
