"""Compatibility with Medium-Blog's public-registry transport, frozen by value.

``transports.registry`` replaces the public-registry transport of Medium-Blog's
``scripts/research_data.py`` at ``SOURCE_COMMIT``. No code was copied from it (its licence is
Apache-2.0 and the decision on reusing it is pending); this file checks that the behaviour is
the same where it should be:

* the URL each pinned file is read from (``PublicRegistryMirror``, lines 117-126), including the
  percent-encoding of every kind of character a registry path may hold, and which location is
  kept when the same bytes are selected twice;
* the requests and waits of one read under a sequence of answers (``open_reader``, lines
  129-165): the same URL every time, retries of 429, 5xx and connection failures with waits of
  1, 2 and 4 seconds, four attempts at most, and no retry of a redirect or another error;
* the ``registry_downloads`` arithmetic of a project's report (lines 206-211), and the files a
  materialisation downloads from the registry, for workspaces and caches in several states.

The code between the ``shared cases`` markers below is the case code. It was run, extracted
from this file, against Medium-Blog's module at ``SOURCE_COMMIT`` with the lab's
``research/raw.py`` and ``research/raw_contracts.py`` at ``LAB_COMMIT`` (identical at the lab
commit Medium-Blog's workflows pin), on Python 3.11, 3.12, 3.13 and 3.14, which agreed. Its
results are frozen in ``FROZEN``. Nothing was fetched: the registry was played by
``FakeOpener`` there as here. The runner gave the block the standard-library names this module
imports above it.

Deliberate differences, checked here as such: the User-Agent is ``data-platform-access``
instead of ``Medium-Blog reproducibility``; each request's timeout is ``DEFAULT_TIMEOUT``
(Medium-Blog's is 300 seconds); and the transport verifies the size and SHA-256 itself before
it hands the bytes on, where Medium-Blog leaves that to the lab's resolver.
"""

from __future__ import annotations

import hashlib
import io
from collections.abc import Iterator
from email.message import Message
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.parse import quote

import pytest
from support.network_guard import NetworkGuard, network_guard

from data_platform_access.transports.registry import (
    DEFAULT_TIMEOUT,
    RegistryError,
    RegistryFile,
    RegistryLocation,
    RegistryRefused,
    RegistryTransport,
    registry_downloads,
)

SOURCE_REPOSITORY = "https://github.com/DiogoRibeiro7/Medium-Blog"
SOURCE_COMMIT = "df3517ccc278588d742f2944983417a479074414"
LAB_COMMIT = "d8ad4d5172dd04691b3c634fe0d9690c249b4dc3"
MEDIUM_BLOG_USER_AGENT = "Medium-Blog reproducibility"


@pytest.fixture(autouse=True)
def _offline() -> Iterator[NetworkGuard]:
    with network_guard() as guard:
        yield guard


# --- shared cases: begin ---
COMMIT_A = "1111111111111111111111111111111111111111"
COMMIT_B = "abcdefabcdefabcdefabcdefabcdefabcdefabcd"
PAYLOADS = {
    "alpha": b"year,value\n2020,1\n",
    "beta": b"year,value\n2021,2\n2022,3\n",
    "gamma": b"id,name\n1,example\n",
    "empty": b"",
}


def digest(payload: bytes) -> str:
    return hashlib.sha256(payload).hexdigest()


def registry_url(commit: str, dataset: str, path: str) -> str:
    """How the registry's own contracts spell a file's URL (canonical percent-encoding)."""
    quoted = quote(f"datasets/{dataset}/{path}", safe="/")
    return f"https://raw.githubusercontent.com/DiogoRibeiro7/data/{commit}/{quoted}"


URL_CASES = [
    # (commit, dataset, path below datasets/<dataset>/)
    (COMMIT_A, "example", "raw/example.csv"),
    (COMMIT_A, "example", "a b.csv"),
    (COMMIT_A, "example", "café/données.csv"),
    (COMMIT_A, "example", "50%.csv"),
    (COMMIT_A, "example", "r#1.csv"),
    (COMMIT_A, "example", "x+y,z=1&w(2)!$'@;.csv"),
    (COMMIT_A, "example", "~tilde/under_score-dash.v1.csv"),
    (COMMIT_A, "example", "[brackets]{braces}^`.csv"),
    (COMMIT_A, "example", "日本語/データ.json"),
    (COMMIT_A, "example", "%41%2F.csv"),
    (COMMIT_B, "multi-word-dataset-2", "deep/er/path/file.parquet"),
    (COMMIT_B, "example", ".hidden/file"),
    (COMMIT_B, "example", "tab-free name with  two spaces.txt"),
]

SELECTION_CASES = [
    # Lists of (commit, dataset, path, payload name, size adjustment).
    [(COMMIT_A, "example", "a.csv", "alpha", 0), (COMMIT_A, "example", "b.csv", "beta", 0)],
    [(COMMIT_A, "example", "a.csv", "alpha", 0), (COMMIT_B, "other", "copy.csv", "alpha", 0)],
    [(COMMIT_B, "other", "copy.csv", "alpha", 0), (COMMIT_A, "example", "a.csv", "alpha", 0)],
    [(COMMIT_A, "example", "a.csv", "alpha", 0), (COMMIT_A, "example", "a.csv", "alpha", 0)],
    [(COMMIT_A, "example", "a.csv", "alpha", 0), (COMMIT_A, "example", "b.csv", "alpha", 1)],
    [],
]

DOWNLOAD_CASES: list[dict[str, Any]] = [
    {
        "name": "one file, nothing local",
        "flat": True,
        "contracts": [("example", COMMIT_A, [("raw/example.csv", "alpha")])],
        "workspace": [],
        "cache": [],
        "backend": "registry",
    },
    {
        "name": "one file, already cached",
        "flat": True,
        "contracts": [("example", COMMIT_A, [("raw/example.csv", "alpha")])],
        "workspace": [],
        "cache": ["alpha"],
        "backend": "registry",
    },
    {
        "name": "one file, already in the workspace",
        "flat": True,
        "contracts": [("example", COMMIT_A, [("raw/example.csv", "alpha")])],
        "workspace": [("example", "raw/example.csv")],
        "cache": [],
        "backend": "registry",
    },
    {
        "name": "two contracts, the same bytes in both",
        "flat": False,
        "contracts": [
            ("example", COMMIT_A, [("raw/a.csv", "alpha"), ("raw/b.csv", "beta")]),
            ("other", COMMIT_B, [("copy.csv", "alpha"), ("c.csv", "gamma")]),
        ],
        "workspace": [],
        "cache": [],
        "backend": "registry",
    },
    {
        "name": "workspace, cache and registry together",
        "flat": False,
        "contracts": [
            ("example", COMMIT_A, [("raw/a.csv", "alpha"), ("raw/b.csv", "beta")]),
            ("other", COMMIT_B, [("c.csv", "gamma"), ("empty.csv", "empty")]),
        ],
        "workspace": [("example", "raw/a.csv")],
        "cache": ["gamma"],
        "backend": "registry",
    },
    {
        "name": "one destination named by two contracts",
        "flat": True,
        "contracts": [
            ("example", COMMIT_A, [("shared.csv", "alpha"), ("b.csv", "beta")]),
            ("other", COMMIT_B, [("shared.csv", "alpha")]),
        ],
        "workspace": [],
        "cache": [],
        "backend": "registry",
    },
    {
        "name": "everything local",
        "flat": False,
        "contracts": [("example", COMMIT_A, [("raw/a.csv", "alpha"), ("raw/b.csv", "beta")])],
        "workspace": [("example", "raw/b.csv")],
        "cache": ["alpha"],
        "backend": "registry",
    },
    {
        "name": "offline from the cache",
        "flat": False,
        "contracts": [("example", COMMIT_A, [("raw/a.csv", "alpha"), ("raw/b.csv", "beta")])],
        "workspace": [],
        "cache": ["alpha", "beta"],
        "backend": "offline",
    },
    {
        "name": "the mirror instead of the registry",
        "flat": False,
        "contracts": [
            ("example", COMMIT_A, [("raw/a.csv", "alpha"), ("raw/b.csv", "beta")]),
            ("other", COMMIT_B, [("c.csv", "gamma")]),
        ],
        "workspace": [("other", "c.csv")],
        "cache": [],
        "backend": "r2",
    },
]

RETRY_CASES = [
    ["ok"],
    ["503", "ok"],
    ["500", "502", "504", "ok"],
    ["429", "ok"],
    ["urlerror", "timeout", "reset", "ok"],
    ["503", "503", "503", "503"],
    ["reset", "reset", "reset", "reset", "ok"],
    ["429", "429", "429", "503", "ok"],
    ["301"],
    ["302", "ok"],
    ["307"],
    ["308"],
    ["400"],
    ["403", "ok"],
    ["404"],
    ["410"],
    ["503", "404", "ok"],
    ["timeout", "302", "ok"],
]
RETRY_FILE = (COMMIT_A, "example", "raw/example.csv", "alpha")
REDIRECT_TARGET = "https://objects.example.invalid/blob?X-Signature=fake-signature"


class FakeResponse:
    """A 200 answer of the URL it was asked for, as urllib returns it."""

    def __init__(self, url: str, payload: bytes) -> None:
        self.url = url
        self.status = 200
        self.headers = Message()
        self.headers["Content-Length"] = str(len(payload))
        self._body = io.BytesIO(payload)
        self.closed = False

    def geturl(self) -> str:
        return self.url

    def read(self, size: int = -1) -> bytes:
        return self._body.read(size)

    def close(self) -> None:
        self.closed = True

    def __enter__(self) -> FakeResponse:
        return self

    def __exit__(self, *exc_info: object) -> None:
        self.close()


class FakeOpener:
    """Plays the registry: answers each request with the next outcome and records it.

    An outcome is ``"ok"`` (the payload of the URL asked for), an HTTP status (raised as
    ``HTTPError``, as urllib does, with a ``Location`` for a redirect), ``"urlerror"``,
    ``"timeout"`` or ``"reset"``. Without outcomes every request is answered ``"ok"``.
    """

    def __init__(self, payloads: dict[str, bytes], outcomes: list[str] | None = None) -> None:
        self.payloads = payloads
        self.outcomes = list(outcomes) if outcomes is not None else None
        self.requests: list[dict[str, object]] = []

    def open(self, fullurl: Any, data: None = None, timeout: float = 0.0) -> FakeResponse:
        self.requests.append(
            {
                "url": fullurl.full_url,
                "method": fullurl.get_method(),
                "user_agent": fullurl.get_header("User-agent"),
                "accept_encoding": fullurl.get_header("Accept-encoding"),
            }
        )
        outcome = "ok" if self.outcomes is None else self.outcomes.pop(0)
        url = fullurl.full_url
        if outcome == "ok":
            return FakeResponse(url, self.payloads[url])
        if outcome == "urlerror":
            raise URLError("name resolution failed")
        if outcome == "timeout":
            raise TimeoutError("timed out")
        if outcome == "reset":
            raise ConnectionResetError("connection reset")
        headers = Message()
        if outcome.startswith("3"):
            headers["Location"] = REDIRECT_TARGET
        raise HTTPError(url, int(outcome), "stand-in", headers, io.BytesIO(b""))


# --- shared cases: end ---


def _registry_file(commit: str, dataset: str, path: str, payload: bytes, adjust: int = 0) -> Any:
    location = RegistryLocation(commit, f"datasets/{dataset}/{path}")
    return RegistryFile(location, digest(payload), len(payload) + adjust)


def test_the_cases_cover_what_is_frozen() -> None:
    assert [case["name"] for case in DOWNLOAD_CASES] == list(FROZEN["downloads"])
    assert len(URL_CASES) == len(FROZEN["urls"])
    assert len(SELECTION_CASES) == len(FROZEN["selections"])
    assert len(RETRY_CASES) == len(FROZEN["retries"])


@pytest.mark.parametrize("index", range(len(URL_CASES)))
def test_each_pinned_file_is_read_from_the_same_url(index: int) -> None:
    commit, dataset, path = URL_CASES[index]
    location = RegistryLocation(commit, f"datasets/{dataset}/{path}")
    assert location.url == FROZEN["urls"][index]
    assert location.url == registry_url(commit, dataset, path)
    assert RegistryLocation.from_url(location.url) == location


@pytest.mark.parametrize("index", range(len(SELECTION_CASES)))
def test_the_same_locations_are_kept_when_bytes_are_selected_twice(index: int) -> None:
    files = [
        _registry_file(commit, dataset, path, PAYLOADS[name], adjust)
        for commit, dataset, path, name, adjust in SELECTION_CASES[index]
    ]
    expected = FROZEN["selections"][index]
    if expected == "refused":
        with pytest.raises(RegistryRefused):
            RegistryTransport(files, opener=FakeOpener({}))
        return
    transport = RegistryTransport(files, opener=FakeOpener({}))
    assert {key: item.url for key, item in transport.files.items()} == expected


@pytest.mark.parametrize("index", range(len(RETRY_CASES)))
def test_one_read_makes_the_same_requests_and_waits(index: int) -> None:
    commit, dataset, path, name = RETRY_FILE
    selected = _registry_file(commit, dataset, path, PAYLOADS[name])
    opener = FakeOpener({selected.url: PAYLOADS[name]}, RETRY_CASES[index])
    waits: list[float] = []
    transport = RegistryTransport([selected], opener=opener, sleep=waits.append)
    try:
        with transport.open_reader(selected.key) as (size, stream):
            result: object = ("ok", size, digest(stream.read()))
    except RegistryError:
        result = "error"
    frozen = FROZEN["retries"][index]
    assert result == frozen["result"]
    assert waits == frozen["waits"]
    assert [request["url"] for request in opener.requests] == frozen["urls"]
    for request in opener.requests:
        assert request["method"] == frozen["method"]
        assert request["accept_encoding"] == frozen["accept_encoding"]
        # The deliberate difference in the headers.
        assert frozen["user_agent"] == MEDIUM_BLOG_USER_AGENT
        assert request["user_agent"] == "data-platform-access"


@pytest.mark.parametrize("name", [case["name"] for case in DOWNLOAD_CASES])
def test_the_download_arithmetic_and_the_registry_downloads_agree(name: str) -> None:
    case = next(case for case in DOWNLOAD_CASES if case["name"] == name)
    frozen = FROZEN["downloads"][name]
    assert registry_downloads(frozen["report"]) == frozen["registry_downloads"]
    files = [
        _registry_file(commit, dataset, path, PAYLOADS[payload])
        for dataset, commit, entries in case["contracts"]
        for path, payload in entries
    ]
    opener = FakeOpener({item.url: PAYLOADS[_payload_name(item)] for item in files})
    transport = RegistryTransport(files, opener=opener)
    for key, url in frozen["registry_requests"]:
        with transport.open_reader(key) as (size, stream):
            assert digest(stream.read()) == key.removeprefix("sha256/")
            assert size == transport.files[key].size_bytes
        assert opener.requests[-1]["url"] == url
    assert len(opener.requests) == frozen["registry_downloads"]


def _payload_name(item: RegistryFile) -> str:
    return next(name for name, payload in PAYLOADS.items() if digest(payload) == item.sha256)


def test_the_timeout_is_the_one_deliberate_difference_in_how_a_request_is_made() -> None:
    commit, dataset, path, name = RETRY_FILE
    selected = _registry_file(commit, dataset, path, PAYLOADS[name])
    timeouts: list[float] = []

    class Recording(FakeOpener):
        def open(self, fullurl: Any, data: None = None, timeout: float = 0.0) -> FakeResponse:
            timeouts.append(timeout)
            return super().open(fullurl, data, timeout)

    transport = RegistryTransport([selected], opener=Recording({selected.url: PAYLOADS[name]}))
    with transport.open_reader(selected.key):
        pass
    assert timeouts == [DEFAULT_TIMEOUT] and FROZEN["timeout"] != DEFAULT_TIMEOUT


FROZEN: dict[str, Any] = {
    "urls": [
        "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/raw/example.csv",
        "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/a%20b.csv",
        "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/caf%C3%A9/donn%C3%A9es.csv",
        "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/50%25.csv",
        "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/r%231.csv",
        "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/x%2By%2Cz%3D1%26w%282%29%21%24%27%40%3B.csv",
        "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/~tilde/under_score-dash.v1.csv",
        "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/%5Bbrackets%5D%7Bbraces%7D%5E%60.csv",
        "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/%E6%97%A5%E6%9C%AC%E8%AA%9E/%E3%83%87%E3%83%BC%E3%82%BF.json",
        "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/%2541%252F.csv",
        "https://raw.githubusercontent.com/DiogoRibeiro7/data/abcdefabcdefabcdefabcdefabcdefabcdefabcd/datasets/multi-word-dataset-2/deep/er/path/file.parquet",
        "https://raw.githubusercontent.com/DiogoRibeiro7/data/abcdefabcdefabcdefabcdefabcdefabcdefabcd/datasets/example/.hidden/file",
        "https://raw.githubusercontent.com/DiogoRibeiro7/data/abcdefabcdefabcdefabcdefabcdefabcdefabcd/datasets/example/tab-free%20name%20with%20%20two%20spaces.txt",
    ],
    "selections": [
        {
            "sha256/840ed970a03453c93c10d4c2f3877930105f2f037ca7127c1ad2494cec45f45a": "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/b.csv",
            "sha256/9c794a82215a8c3598103c1cfa913ee3eaa111b107ed6ddc1514f010399e1066": "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/a.csv",
        },
        {
            "sha256/9c794a82215a8c3598103c1cfa913ee3eaa111b107ed6ddc1514f010399e1066": "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/a.csv"
        },
        {
            "sha256/9c794a82215a8c3598103c1cfa913ee3eaa111b107ed6ddc1514f010399e1066": "https://raw.githubusercontent.com/DiogoRibeiro7/data/abcdefabcdefabcdefabcdefabcdefabcdefabcd/datasets/other/copy.csv"
        },
        {
            "sha256/9c794a82215a8c3598103c1cfa913ee3eaa111b107ed6ddc1514f010399e1066": "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/a.csv"
        },
        "refused",
        {},
    ],
    "retries": [
        {
            "accept_encoding": "identity",
            "method": "GET",
            "result": (
                "ok",
                18,
                "9c794a82215a8c3598103c1cfa913ee3eaa111b107ed6ddc1514f010399e1066",
            ),
            "urls": [
                "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/raw/example.csv"
            ],
            "user_agent": "Medium-Blog reproducibility",
            "waits": [],
        },
        {
            "accept_encoding": "identity",
            "method": "GET",
            "result": (
                "ok",
                18,
                "9c794a82215a8c3598103c1cfa913ee3eaa111b107ed6ddc1514f010399e1066",
            ),
            "urls": [
                "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/raw/example.csv",
                "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/raw/example.csv",
            ],
            "user_agent": "Medium-Blog reproducibility",
            "waits": [1],
        },
        {
            "accept_encoding": "identity",
            "method": "GET",
            "result": (
                "ok",
                18,
                "9c794a82215a8c3598103c1cfa913ee3eaa111b107ed6ddc1514f010399e1066",
            ),
            "urls": [
                "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/raw/example.csv",
                "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/raw/example.csv",
                "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/raw/example.csv",
                "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/raw/example.csv",
            ],
            "user_agent": "Medium-Blog reproducibility",
            "waits": [1, 2, 4],
        },
        {
            "accept_encoding": "identity",
            "method": "GET",
            "result": (
                "ok",
                18,
                "9c794a82215a8c3598103c1cfa913ee3eaa111b107ed6ddc1514f010399e1066",
            ),
            "urls": [
                "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/raw/example.csv",
                "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/raw/example.csv",
            ],
            "user_agent": "Medium-Blog reproducibility",
            "waits": [1],
        },
        {
            "accept_encoding": "identity",
            "method": "GET",
            "result": (
                "ok",
                18,
                "9c794a82215a8c3598103c1cfa913ee3eaa111b107ed6ddc1514f010399e1066",
            ),
            "urls": [
                "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/raw/example.csv",
                "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/raw/example.csv",
                "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/raw/example.csv",
                "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/raw/example.csv",
            ],
            "user_agent": "Medium-Blog reproducibility",
            "waits": [1, 2, 4],
        },
        {
            "accept_encoding": "identity",
            "method": "GET",
            "result": "error",
            "urls": [
                "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/raw/example.csv",
                "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/raw/example.csv",
                "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/raw/example.csv",
                "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/raw/example.csv",
            ],
            "user_agent": "Medium-Blog reproducibility",
            "waits": [1, 2, 4],
        },
        {
            "accept_encoding": "identity",
            "method": "GET",
            "result": "error",
            "urls": [
                "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/raw/example.csv",
                "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/raw/example.csv",
                "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/raw/example.csv",
                "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/raw/example.csv",
            ],
            "user_agent": "Medium-Blog reproducibility",
            "waits": [1, 2, 4],
        },
        {
            "accept_encoding": "identity",
            "method": "GET",
            "result": "error",
            "urls": [
                "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/raw/example.csv",
                "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/raw/example.csv",
                "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/raw/example.csv",
                "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/raw/example.csv",
            ],
            "user_agent": "Medium-Blog reproducibility",
            "waits": [1, 2, 4],
        },
        {
            "accept_encoding": "identity",
            "method": "GET",
            "result": "error",
            "urls": [
                "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/raw/example.csv"
            ],
            "user_agent": "Medium-Blog reproducibility",
            "waits": [],
        },
        {
            "accept_encoding": "identity",
            "method": "GET",
            "result": "error",
            "urls": [
                "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/raw/example.csv"
            ],
            "user_agent": "Medium-Blog reproducibility",
            "waits": [],
        },
        {
            "accept_encoding": "identity",
            "method": "GET",
            "result": "error",
            "urls": [
                "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/raw/example.csv"
            ],
            "user_agent": "Medium-Blog reproducibility",
            "waits": [],
        },
        {
            "accept_encoding": "identity",
            "method": "GET",
            "result": "error",
            "urls": [
                "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/raw/example.csv"
            ],
            "user_agent": "Medium-Blog reproducibility",
            "waits": [],
        },
        {
            "accept_encoding": "identity",
            "method": "GET",
            "result": "error",
            "urls": [
                "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/raw/example.csv"
            ],
            "user_agent": "Medium-Blog reproducibility",
            "waits": [],
        },
        {
            "accept_encoding": "identity",
            "method": "GET",
            "result": "error",
            "urls": [
                "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/raw/example.csv"
            ],
            "user_agent": "Medium-Blog reproducibility",
            "waits": [],
        },
        {
            "accept_encoding": "identity",
            "method": "GET",
            "result": "error",
            "urls": [
                "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/raw/example.csv"
            ],
            "user_agent": "Medium-Blog reproducibility",
            "waits": [],
        },
        {
            "accept_encoding": "identity",
            "method": "GET",
            "result": "error",
            "urls": [
                "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/raw/example.csv"
            ],
            "user_agent": "Medium-Blog reproducibility",
            "waits": [],
        },
        {
            "accept_encoding": "identity",
            "method": "GET",
            "result": "error",
            "urls": [
                "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/raw/example.csv",
                "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/raw/example.csv",
            ],
            "user_agent": "Medium-Blog reproducibility",
            "waits": [1],
        },
        {
            "accept_encoding": "identity",
            "method": "GET",
            "result": "error",
            "urls": [
                "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/raw/example.csv",
                "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/raw/example.csv",
            ],
            "user_agent": "Medium-Blog reproducibility",
            "waits": [1],
        },
    ],
    "downloads": {
        "one file, nothing local": {
            "report": {
                "cache_hits": 0,
                "r2_downloads": 0,
                "unique_destinations": 1,
                "workspace_reused": 0,
            },
            "registry_downloads": 1,
            "registry_requests": [
                (
                    "sha256/9c794a82215a8c3598103c1cfa913ee3eaa111b107ed6ddc1514f010399e1066",
                    "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/raw/example.csv",
                )
            ],
        },
        "one file, already cached": {
            "report": {
                "cache_hits": 1,
                "r2_downloads": 0,
                "unique_destinations": 1,
                "workspace_reused": 0,
            },
            "registry_downloads": 0,
            "registry_requests": [],
        },
        "one file, already in the workspace": {
            "report": {
                "cache_hits": 0,
                "r2_downloads": 0,
                "unique_destinations": 1,
                "workspace_reused": 1,
            },
            "registry_downloads": 0,
            "registry_requests": [],
        },
        "two contracts, the same bytes in both": {
            "report": {
                "cache_hits": 1,
                "r2_downloads": 0,
                "unique_destinations": 4,
                "workspace_reused": 0,
            },
            "registry_downloads": 3,
            "registry_requests": [
                (
                    "sha256/9c794a82215a8c3598103c1cfa913ee3eaa111b107ed6ddc1514f010399e1066",
                    "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/raw/a.csv",
                ),
                (
                    "sha256/840ed970a03453c93c10d4c2f3877930105f2f037ca7127c1ad2494cec45f45a",
                    "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/raw/b.csv",
                ),
                (
                    "sha256/9155b6c1612dfa5098ac2c096ec0a3c3241f4886550f3e43ed9e9f43ac76de78",
                    "https://raw.githubusercontent.com/DiogoRibeiro7/data/abcdefabcdefabcdefabcdefabcdefabcdefabcd/datasets/other/c.csv",
                ),
            ],
        },
        "workspace, cache and registry together": {
            "report": {
                "cache_hits": 1,
                "r2_downloads": 0,
                "unique_destinations": 4,
                "workspace_reused": 1,
            },
            "registry_downloads": 2,
            "registry_requests": [
                (
                    "sha256/840ed970a03453c93c10d4c2f3877930105f2f037ca7127c1ad2494cec45f45a",
                    "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/raw/b.csv",
                ),
                (
                    "sha256/e3b0c44298fc1c149afbf4c8996fb92427ae41e4649b934ca495991b7852b855",
                    "https://raw.githubusercontent.com/DiogoRibeiro7/data/abcdefabcdefabcdefabcdefabcdefabcdefabcd/datasets/other/empty.csv",
                ),
            ],
        },
        "one destination named by two contracts": {
            "report": {
                "cache_hits": 0,
                "r2_downloads": 0,
                "unique_destinations": 2,
                "workspace_reused": 0,
            },
            "registry_downloads": 2,
            "registry_requests": [
                (
                    "sha256/9c794a82215a8c3598103c1cfa913ee3eaa111b107ed6ddc1514f010399e1066",
                    "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/shared.csv",
                ),
                (
                    "sha256/840ed970a03453c93c10d4c2f3877930105f2f037ca7127c1ad2494cec45f45a",
                    "https://raw.githubusercontent.com/DiogoRibeiro7/data/1111111111111111111111111111111111111111/datasets/example/b.csv",
                ),
            ],
        },
        "everything local": {
            "report": {
                "cache_hits": 1,
                "r2_downloads": 0,
                "unique_destinations": 2,
                "workspace_reused": 1,
            },
            "registry_downloads": 0,
            "registry_requests": [],
        },
        "offline from the cache": {
            "report": {
                "cache_hits": 2,
                "r2_downloads": 0,
                "unique_destinations": 2,
                "workspace_reused": 0,
            },
            "registry_downloads": 0,
            "registry_requests": [],
        },
        "the mirror instead of the registry": {
            "report": {
                "cache_hits": 0,
                "r2_downloads": 2,
                "unique_destinations": 3,
                "workspace_reused": 1,
            },
            "registry_downloads": 0,
            "registry_requests": [],
        },
    },
    "timeout": 300,
}
"""Medium-Blog's results for the shared cases, keyed as the tests above read them."""
