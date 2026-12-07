"""Compatibility with the lab's check of registry URLs and paths, frozen by value.

``RegistryLocation`` adapts two checks of the lab's ``research/raw_contracts.py`` at
``LAB_COMMIT``: the URL conditions of ``read_raw_contract`` (lines 115-126: https, the host
``raw.githubusercontent.com``, no query or fragment, a path under
``/DiogoRibeiro7/data/<commit>/datasets/<id>/`` decoded once) with its commit and dataset
patterns (lines 17-18), and the segment rules of ``_relative`` (lines 34-52). A raw contract
the lab accepts must not start failing here for a reason the lab does not have, and nothing the
lab refuses may pass here.

The code between the ``shared cases`` markers below is the case code. It was run, extracted
from this file, against the lab's module at ``LAB_COMMIT`` (a ``git archive`` export of
``python/src``) on Python 3.11, 3.12, 3.13 and 3.14, which agreed: each URL as the one file of a
canonical v1 contract whose dataset is the case's and whose commit is ``COMMIT``, read by
``read_raw_contract``; each path given to ``_relative``. The results are frozen in
``FROZEN_URLS`` and ``FROZEN_PATHS``.

Paths are judged exactly as the lab judges them. URLs the lab refuses are refused here; URLs
both accept give the same repository path, with the case's commit and dataset; and the URLs the
lab accepts but this module refuses are exactly those in ``STRICTER``, each with its reason.
"""

from __future__ import annotations

from collections.abc import Iterator

import pytest
from support.network_guard import NetworkGuard, network_guard

from data_platform_access.transports.registry import RegistryLocation, RegistryRefused

LAB_COMMIT = "d8ad4d5172dd04691b3c634fe0d9690c249b4dc3"


@pytest.fixture(autouse=True)
def _offline() -> Iterator[NetworkGuard]:
    with network_guard() as guard:
        yield guard


# --- shared cases: begin ---
COMMIT = "0123456789abcdef0123456789abcdef01234567"
BASE = f"https://raw.githubusercontent.com/DiogoRibeiro7/data/{COMMIT}"
URL_CASES = [
    # (the contract's dataset, the file's URL)
    ("example", f"{BASE}/datasets/example/raw/values.csv"),
    ("example", f"{BASE}/datasets/example/metadata.yaml"),
    ("multi-word-2", f"{BASE}/datasets/multi-word-2/deep/er/file.parquet"),
    ("example", f"{BASE}/datasets/example/a%20b.csv"),
    ("example", f"{BASE}/datasets/example/a b.csv"),
    ("example", f"{BASE}/datasets/example/caf%C3%A9.csv"),
    ("example", f"{BASE}/datasets/example/caf%c3%a9.csv"),
    ("example", f"{BASE}/datasets/example/café.csv"),
    ("example", f"{BASE}/datasets/example/%7Ehome.csv"),
    ("example", f"{BASE}/datasets/example/a%2Fb.csv"),
    ("example", f"{BASE}/datasets/example/a%2fb.csv"),
    ("example", f"{BASE}/datasets/example/a%252Fb.csv"),
    ("example", f"{BASE}/datasets/example/50%25.csv"),
    ("example", f"{BASE}/datasets/example/a%zz.csv"),
    ("example", f"{BASE}/datasets/example/r%23n.csv"),
    ("example", f"{BASE}/datasets/example/a.csv;version=1"),
    ("example", f"{BASE}/datasets/example/.hidden"),
    ("example", f"{BASE}/datasets/example/...a"),
    # Another scheme, host, port, user, owner or repository.
    (
        "example",
        f"http://raw.githubusercontent.com/DiogoRibeiro7/data/{COMMIT}/datasets/example/a.csv",
    ),
    (
        "example",
        f"ftp://raw.githubusercontent.com/DiogoRibeiro7/data/{COMMIT}/datasets/example/a.csv",
    ),
    (
        "example",
        f"https://raw.githubusercontent.com:443/DiogoRibeiro7/data/{COMMIT}/datasets/example/a.csv",
    ),
    (
        "example",
        f"https://user:fake-token@raw.githubusercontent.com/DiogoRibeiro7/data/{COMMIT}/datasets/example/a.csv",
    ),
    (
        "example",
        f"https://RAW.githubusercontent.com/DiogoRibeiro7/data/{COMMIT}/datasets/example/a.csv",
    ),
    (
        "example",
        f"https://raw.githubusercontent.com.example.invalid/DiogoRibeiro7/data/{COMMIT}/datasets/example/a.csv",
    ),
    ("example", f"https://example.invalid/DiogoRibeiro7/data/{COMMIT}/datasets/example/a.csv"),
    (
        "example",
        f"https://raw.githubusercontent.com/diogoribeiro7/data/{COMMIT}/datasets/example/a.csv",
    ),
    (
        "example",
        f"https://raw.githubusercontent.com/ExampleOwner/data/{COMMIT}/datasets/example/a.csv",
    ),
    (
        "example",
        f"https://raw.githubusercontent.com/DiogoRibeiro7/data-mirror/{COMMIT}/datasets/example/a.csv",
    ),
    ("example", f"//raw.githubusercontent.com/DiogoRibeiro7/data/{COMMIT}/datasets/example/a.csv"),
    # Another ref.
    ("example", "https://raw.githubusercontent.com/DiogoRibeiro7/data/main/datasets/example/a.csv"),
    (
        "example",
        "https://raw.githubusercontent.com/DiogoRibeiro7/data/v1.0.0/datasets/example/a.csv",
    ),
    (
        "example",
        f"https://raw.githubusercontent.com/DiogoRibeiro7/data/{COMMIT[:7]}/datasets/example/a.csv",
    ),
    (
        "example",
        f"https://raw.githubusercontent.com/DiogoRibeiro7/data/{COMMIT.upper()}/datasets/example/a.csv",
    ),
    (
        "example",
        f"https://raw.githubusercontent.com/DiogoRibeiro7/data/%30{COMMIT[1:]}/datasets/example/a.csv",
    ),
    # Outside datasets/<id>/, or an unsafe path.
    ("example", f"{BASE}/README.md"),
    ("example", f"{BASE}/datasets/example"),
    ("example", f"{BASE}/datasets/example/"),
    ("example", f"{BASE}/datasets/other/a.csv"),
    ("example", f"{BASE}/datasets/example/../other/a.csv"),
    ("example", f"{BASE}/datasets/example/%2e%2e/other/a.csv"),
    ("example", f"{BASE}/datasets/example/a%2F..%2Fb.csv"),
    ("example", f"{BASE}/datasets/example/./a.csv"),
    ("example", f"{BASE}/datasets/example//a.csv"),
    ("example", f"{BASE}/datasets/example/raw\\a.csv"),
    ("example", f"{BASE}/datasets/example/raw%5Ca.csv"),
    ("example", f"{BASE}/datasets/example/c:a.csv"),
    ("example", f"{BASE}/datasets/example/a%00.csv"),
    ("example", f"{BASE}/datasets/example/a%0A.csv"),
    ("example", f"{BASE}/datasets/example/a%7F.csv"),
    ("example", f"{BASE}/datasets/example/a%ff.csv"),
    ("example", f"{BASE}/datasets/example/a."),
    ("example", f"{BASE}/datasets/example/a%20"),
    ("example", f"{BASE}/datasets/example/CON"),
    ("example", f"{BASE}/datasets/example/nul.csv"),
    ("example", f"{BASE}/datasets/example/raw/com1.txt"),
    ("example", f"{BASE}/datasets/example/a*.csv"),
    ("example", f"{BASE}/datasets/example/a%3F.csv"),
    ("example", f"{BASE}/datasets/example/a%22.csv"),
    ("example", f"{BASE}/datasets/example/a|.csv"),
    # A query or a fragment.
    ("example", f"{BASE}/datasets/example/a.csv?token=fake-token"),
    ("example", f"{BASE}/datasets/example/a.csv#fake-token"),
    ("example", f"{BASE}/datasets/example/a.csv?"),
    ("example", f"{BASE}/datasets/example/a.csv#"),
    # Spellings the lab normalises (Python's URL parser, or decoding the whole path) first.
    (
        "example",
        f"HTTPS://raw.githubusercontent.com/DiogoRibeiro7/data/{COMMIT}/datasets/example/a.csv",
    ),
    ("example", f"{BASE}/datasets/example/a\t.csv"),
    ("example", f"{BASE}/datasets/example/a\n.csv"),
    ("example", f" {BASE}/datasets/example/a.csv"),
    (
        "example",
        f"https://raw.githubusercontent.com/%44iogoRibeiro7/data/{COMMIT}/datasets/example/a.csv",
    ),
    (
        "example",
        f"https://raw.githubusercontent.com/DiogoRibeiro7%2Fdata/{COMMIT}/datasets/example/a.csv",
    ),
    ("example", f"{BASE}%2Fdatasets/example/a.csv"),
    ("example", f"{BASE}/%64atasets/example/a.csv"),
    ("example", f"{BASE}/datasets%2Fexample/a.csv"),
    # Not a URL.
    ("example", "datasets/example/a.csv"),
]
PATH_CASES = [
    "a.csv",
    "raw/a.csv",
    "",
    ".",
    "..",
    "a/./b",
    "a/../b",
    "a/",
    "/a",
    "a//b",
    "a.",
    "a ",
    " a",
    "a..b",
    "...a",
    "a\x00",
    "a\x1f",
    "a\x7f",
    "a\x80",
    "a\\b",
    "a:b",
    "a*b",
    "a?b",
    'a"b',
    "a<b",
    "a>b",
    "a|b",
    "a#b",
    "a%b",
    "a;b",
    "a b",
    "é",
    "日本",
    "CON",
    "con.txt",
    "Con.tar.gz",
    "AUX",
    "NUL",
    "PRN",
    "COM1",
    "com9.x",
    "COM0",
    "COM10",
    "LPT1",
    "lpt5.csv",
    "CONIN$",
    "COM¹",
    "raw/aux",
    "console",
]
# --- shared cases: end ---

RAW = "https://raw.githubusercontent.com"
STRICTER = {
    f"{BASE}/datasets/example/a.csv?": "an empty query is still a query",
    f"{BASE}/datasets/example/a.csv#": "an empty fragment is still a fragment",
    f"HTTPS://raw.githubusercontent.com/DiogoRibeiro7/data/{COMMIT}/datasets/example/a.csv": (
        "only the exact spelling https://raw.githubusercontent.com/DiogoRibeiro7/data/ is accepted"
    ),
    f"{BASE}/datasets/example/a\t.csv": "a tab is refused, not removed",
    f"{BASE}/datasets/example/a\n.csv": "a line feed is refused, not removed",
    f" {BASE}/datasets/example/a.csv": "leading whitespace is refused, not removed",
    f"{RAW}/DiogoRibeiro7/data/%30{COMMIT[1:]}/datasets/example/a.csv": (
        "the commit is read as spelled, never decoded"
    ),
    f"{RAW}/%44iogoRibeiro7/data/{COMMIT}/datasets/example/a.csv": (
        "the owner and repository are read as spelled, never decoded"
    ),
    f"{RAW}/DiogoRibeiro7%2Fdata/{COMMIT}/datasets/example/a.csv": (
        "the owner and repository are read as spelled, never decoded"
    ),
    f"{BASE}%2Fdatasets/example/a.csv": "the commit ends at the first literal slash",
}
"""URLs the lab accepts after normalising them, refused here; the reason for each."""


def _ours(dataset: str, url: str) -> tuple[str, ...]:
    try:
        location = RegistryLocation.from_url(url)
    except RegistryRefused:
        return ("refused",)
    if location.commit != COMMIT or location.dataset != dataset:
        return ("refused",)
    return ("accepted", location.path)


def test_the_cases_cover_what_is_frozen() -> None:
    assert len(FROZEN_URLS) == len(URL_CASES)
    assert [path for path, _ in FROZEN_PATHS] == PATH_CASES


@pytest.mark.parametrize("index", range(len(URL_CASES)))
def test_a_url_is_judged_as_the_lab_judges_it_or_more_strictly(index: int) -> None:
    dataset, url = URL_CASES[index]
    lab, *detail = FROZEN_URLS[index]
    ours = _ours(dataset, url)
    if lab == "refused" or url in STRICTER:
        assert ours == ("refused",)
    else:
        assert ours == ("accepted", detail[0])


def test_every_stricter_url_is_one_the_lab_accepts() -> None:
    accepted = {
        url for (_, url), (lab, *_) in zip(URL_CASES, FROZEN_URLS, strict=True) if lab == "accepted"
    }
    assert set(STRICTER) <= accepted


@pytest.mark.parametrize("index", range(len(PATH_CASES)))
def test_a_path_is_judged_exactly_as_the_lab_judges_it(index: int) -> None:
    path, lab = FROZEN_PATHS[index]
    try:
        RegistryLocation(COMMIT, f"datasets/example/{path}")
    except RegistryRefused:
        ours = "refused"
    else:
        ours = "accepted"
    assert ours == lab


FROZEN_URLS: list[tuple[str, ...]] = [
    ("accepted", "datasets/example/raw/values.csv"),
    ("accepted", "datasets/example/metadata.yaml"),
    ("accepted", "datasets/multi-word-2/deep/er/file.parquet"),
    ("accepted", "datasets/example/a b.csv"),
    ("accepted", "datasets/example/a b.csv"),
    ("accepted", "datasets/example/café.csv"),
    ("accepted", "datasets/example/café.csv"),
    ("accepted", "datasets/example/café.csv"),
    ("accepted", "datasets/example/~home.csv"),
    ("accepted", "datasets/example/a/b.csv"),
    ("accepted", "datasets/example/a/b.csv"),
    ("accepted", "datasets/example/a%2Fb.csv"),
    ("accepted", "datasets/example/50%.csv"),
    ("accepted", "datasets/example/a%zz.csv"),
    ("accepted", "datasets/example/r#n.csv"),
    ("accepted", "datasets/example/a.csv;version=1"),
    ("accepted", "datasets/example/.hidden"),
    ("accepted", "datasets/example/...a"),
    ("refused", "RawDataError"),
    ("refused", "RawDataError"),
    ("refused", "RawDataError"),
    ("refused", "RawDataError"),
    ("refused", "RawDataError"),
    ("refused", "RawDataError"),
    ("refused", "RawDataError"),
    ("refused", "RawDataError"),
    ("refused", "RawDataError"),
    ("refused", "RawDataError"),
    ("refused", "RawDataError"),
    ("refused", "RawDataError"),
    ("refused", "RawDataError"),
    ("refused", "RawDataError"),
    ("refused", "RawDataError"),
    ("accepted", "datasets/example/a.csv"),
    ("refused", "RawDataError"),
    ("refused", "RawDataError"),
    ("refused", "RawDataError"),
    ("refused", "RawDataError"),
    ("refused", "RawDataError"),
    ("refused", "RawDataError"),
    ("refused", "RawDataError"),
    ("refused", "RawDataError"),
    ("refused", "RawDataError"),
    ("refused", "RawDataError"),
    ("refused", "RawDataError"),
    ("refused", "RawDataError"),
    ("refused", "RawDataError"),
    ("refused", "RawDataError"),
    ("refused", "RawDataError"),
    ("refused", "UnicodeDecodeError"),
    ("refused", "RawDataError"),
    ("refused", "RawDataError"),
    ("refused", "RawDataError"),
    ("refused", "RawDataError"),
    ("refused", "RawDataError"),
    ("refused", "RawDataError"),
    ("refused", "RawDataError"),
    ("refused", "RawDataError"),
    ("refused", "RawDataError"),
    ("refused", "RawDataError"),
    ("refused", "RawDataError"),
    ("accepted", "datasets/example/a.csv"),
    ("accepted", "datasets/example/a.csv"),
    ("accepted", "datasets/example/a.csv"),
    ("accepted", "datasets/example/a.csv"),
    ("accepted", "datasets/example/a.csv"),
    ("accepted", "datasets/example/a.csv"),
    ("accepted", "datasets/example/a.csv"),
    ("accepted", "datasets/example/a.csv"),
    ("accepted", "datasets/example/a.csv"),
    ("accepted", "datasets/example/a.csv"),
    ("accepted", "datasets/example/a.csv"),
    ("refused", "RawDataError"),
]
"""For each URL case, ``("accepted", repository path)`` or ``("refused", error class)``."""
FROZEN_PATHS: list[tuple[str, str]] = [
    ("a.csv", "accepted"),
    ("raw/a.csv", "accepted"),
    ("", "refused"),
    (".", "refused"),
    ("..", "refused"),
    ("a/./b", "refused"),
    ("a/../b", "refused"),
    ("a/", "refused"),
    ("/a", "refused"),
    ("a//b", "refused"),
    ("a.", "refused"),
    ("a ", "refused"),
    (" a", "accepted"),
    ("a..b", "accepted"),
    ("...a", "accepted"),
    ("a\x00", "refused"),
    ("a\x1f", "refused"),
    ("a\x7f", "refused"),
    ("a\x80", "accepted"),
    ("a\\b", "refused"),
    ("a:b", "refused"),
    ("a*b", "refused"),
    ("a?b", "refused"),
    ('a"b', "refused"),
    ("a<b", "refused"),
    ("a>b", "refused"),
    ("a|b", "refused"),
    ("a#b", "accepted"),
    ("a%b", "accepted"),
    ("a;b", "accepted"),
    ("a b", "accepted"),
    ("é", "accepted"),
    ("日本", "accepted"),
    ("CON", "refused"),
    ("con.txt", "refused"),
    ("Con.tar.gz", "refused"),
    ("AUX", "refused"),
    ("NUL", "refused"),
    ("PRN", "refused"),
    ("COM1", "refused"),
    ("com9.x", "refused"),
    ("COM0", "accepted"),
    ("COM10", "accepted"),
    ("LPT1", "refused"),
    ("lpt5.csv", "refused"),
    ("CONIN$", "accepted"),
    ("COM¹", "accepted"),
    ("raw/aux", "refused"),
    ("console", "accepted"),
]
"""``(path, "accepted" or "refused")`` as ``_relative`` judged it."""
