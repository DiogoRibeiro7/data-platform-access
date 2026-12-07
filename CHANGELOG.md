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

<!-- A4 client: client, outputs -->

<!-- A5 raw facade -->

<!-- A6 partitions -->

<!-- A7 placements, targets and router: placements, targets, router -->
