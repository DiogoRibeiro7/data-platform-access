"""The public-registry transport: pinned locations only, redirects refused, verified reads.

Every test runs with all socket connections blocked (``support.network_guard``); requests go
to recording stand-ins for urllib's opener, or through urllib's own opener to a stand-in HTTPS
handler, never to a host.
"""

from __future__ import annotations

import hashlib
import io
import math
import urllib.request
from collections.abc import Callable, Iterator
from email.message import Message
from typing import Any
from urllib.error import HTTPError, URLError
from urllib.request import BaseHandler, Request
from urllib.response import addinfourl

import pytest
from support.network_guard import NetworkBlocked, NetworkGuard, network_guard

from data_platform_access.transports import registry
from data_platform_access.transports.registry import (
    RegistryError,
    RegistryFile,
    RegistryLocation,
    RegistryRefused,
    RegistryTransport,
    RegistryUnavailable,
    RegistryVerificationError,
    registry_downloads,
)

COMMIT = "0123456789abcdef0123456789abcdef01234567"
OTHER_COMMIT = "fedcba9876543210fedcba9876543210fedcba98"
BASE = f"https://raw.githubusercontent.com/DiogoRibeiro7/data/{COMMIT}"
PAYLOAD = b"year,value\n2020,1\n2021,2\n"
DIGEST = hashlib.sha256(PAYLOAD).hexdigest()
SIGNED = "https://objects.example.invalid/blob?X-Signature=fake-signature&token=fake-token"
"""A redirect target that looks signed: it must never appear in an error."""


@pytest.fixture(autouse=True)
def _offline() -> Iterator[NetworkGuard]:
    with network_guard() as guard:
        yield guard


def _file(
    path: str = "datasets/example/raw/values.csv",
    *,
    commit: str = COMMIT,
    payload: bytes = PAYLOAD,
) -> RegistryFile:
    return RegistryFile(
        RegistryLocation(commit, path), hashlib.sha256(payload).hexdigest(), len(payload)
    )


class _Response:
    """A stand-in for urllib's response: records every read and whether it was closed."""

    def __init__(
        self,
        body: bytes | Callable[[int], bytes],
        *,
        url: str,
        status: object = 200,
        headers: dict[str, str] | None = None,
    ) -> None:
        self._body = io.BytesIO(body).read if isinstance(body, bytes) else body
        self.url = url
        self.status = status
        self.headers = Message()
        for name, value in (headers or {}).items():
            self.headers[name] = value
        self.reads: list[int] = []
        self.served = 0
        self.closed = False

    def read(self, size: int = -1) -> bytes:
        self.reads.append(size)
        chunk = self._body(size)
        self.served += len(chunk)
        return chunk

    def close(self) -> None:
        self.closed = True


class _Opener:
    """A stand-in for urllib's opener: each call takes the next outcome and records the call."""

    def __init__(self, *outcomes: _Response | BaseException) -> None:
        self.outcomes = list(outcomes)
        self.calls: list[tuple[Request, float]] = []

    def open(self, fullurl: Request, data: None = None, timeout: float = 0.0) -> _Response:
        self.calls.append((fullurl, timeout))
        outcome = self.outcomes.pop(0)
        if isinstance(outcome, BaseException):
            raise outcome
        return outcome

    @property
    def urls(self) -> list[str]:
        return [request.full_url for request, _ in self.calls]


def _http_error(url: str, code: int, location: str | None = None) -> HTTPError:
    headers = Message()
    if location is not None:
        headers["Location"] = location
    return HTTPError(url, code, "server message with fake-token", headers, io.BytesIO(b""))


def _read(transport: RegistryTransport, key: str) -> tuple[int, bytes]:
    with transport.open_reader(key) as (size, stream):
        return size, stream.read()


def _assert_safe(error: RegistryError) -> None:
    """No query string, token, signed URL or server message, and nothing attached."""
    for text in (str(error), repr(error)):
        assert "?" not in text and "token" not in text and "signature" not in text.lower()
        assert "server message" not in text
    assert error.__cause__ is None and error.__context__ is None


# Locations ---------------------------------------------------------------------------------


def test_a_location_gives_its_commit_dataset_path_and_canonical_url() -> None:
    location = RegistryLocation.from_url(f"{BASE}/datasets/example/raw/values.csv")
    assert location == RegistryLocation(COMMIT, "datasets/example/raw/values.csv")
    assert location.dataset == "example"
    assert location.url == f"{BASE}/datasets/example/raw/values.csv"


@pytest.mark.parametrize(
    ("encoded", "path", "canonical"),
    [
        ("a%20b.csv", "a b.csv", "a%20b.csv"),
        ("caf%C3%A9.csv", "café.csv", "caf%C3%A9.csv"),
        ("caf%c3%a9.csv", "café.csv", "caf%C3%A9.csv"),
        ("%7Ehome.csv", "~home.csv", "~home.csv"),
        ("50%25.csv", "50%.csv", "50%25.csv"),
        ("a%2Fb.csv", "a/b.csv", "a/b.csv"),
        ("r%23n.csv", "r#n.csv", "r%23n.csv"),
        (
            "x+y,z=1&w(2)!$'@;.csv",
            "x+y,z=1&w(2)!$'@;.csv",
            "x%2By%2Cz%3D1%26w%282%29%21%24%27%40%3B.csv",
        ),
    ],
)
def test_the_path_is_decoded_once_and_requested_in_canonical_form(
    encoded: str, path: str, canonical: str
) -> None:
    location = RegistryLocation.from_url(f"{BASE}/datasets/example/{encoded}")
    assert location.path == f"datasets/example/{path}"
    assert location.url == f"{BASE}/datasets/example/{canonical}"
    assert RegistryLocation.from_url(location.url) == location


REFUSED_URLS = [
    # Not https, or not exactly the registry's host.
    f"http://raw.githubusercontent.com/DiogoRibeiro7/data/{COMMIT}/datasets/example/a.csv",
    f"HTTPS://raw.githubusercontent.com/DiogoRibeiro7/data/{COMMIT}/datasets/example/a.csv",
    f"ftp://raw.githubusercontent.com/DiogoRibeiro7/data/{COMMIT}/datasets/example/a.csv",
    f"https://raw.githubusercontent.com:443/DiogoRibeiro7/data/{COMMIT}/datasets/example/a.csv",
    f"https://user:fake-token@raw.githubusercontent.com/DiogoRibeiro7/data/{COMMIT}/datasets/example/a.csv",
    f"https://RAW.githubusercontent.com/DiogoRibeiro7/data/{COMMIT}/datasets/example/a.csv",
    f"https://raw.githubusercontent.com.example.invalid/DiogoRibeiro7/data/{COMMIT}/datasets/example/a.csv",
    f"https://example.invalid/raw.githubusercontent.com/DiogoRibeiro7/data/{COMMIT}/datasets/example/a.csv",
    f"https://github.com/DiogoRibeiro7/data/raw/{COMMIT}/datasets/example/a.csv",
    f"//raw.githubusercontent.com/DiogoRibeiro7/data/{COMMIT}/datasets/example/a.csv",
    # Another owner or repository.
    f"https://raw.githubusercontent.com/diogoribeiro7/data/{COMMIT}/datasets/example/a.csv",
    f"https://raw.githubusercontent.com/ExampleOwner/data/{COMMIT}/datasets/example/a.csv",
    f"https://raw.githubusercontent.com/DiogoRibeiro7/data-mirror/{COMMIT}/datasets/example/a.csv",
    f"https://raw.githubusercontent.com/DiogoRibeiro7/Data/{COMMIT}/datasets/example/a.csv",
    f"https://raw.githubusercontent.com/DiogoRibeiro7/data/../other/{COMMIT}/datasets/example/a.csv",
    # A short, symbolic or uppercase ref.
    "https://raw.githubusercontent.com/DiogoRibeiro7/data/main/datasets/example/a.csv",
    "https://raw.githubusercontent.com/DiogoRibeiro7/data/latest/datasets/example/a.csv",
    "https://raw.githubusercontent.com/DiogoRibeiro7/data/HEAD/datasets/example/a.csv",
    "https://raw.githubusercontent.com/DiogoRibeiro7/data/v1.0.0/datasets/example/a.csv",
    "https://raw.githubusercontent.com/DiogoRibeiro7/data/refs/heads/main/datasets/example/a.csv",
    f"https://raw.githubusercontent.com/DiogoRibeiro7/data/{COMMIT[:7]}/datasets/example/a.csv",
    f"https://raw.githubusercontent.com/DiogoRibeiro7/data/{COMMIT[:39]}/datasets/example/a.csv",
    f"https://raw.githubusercontent.com/DiogoRibeiro7/data/{COMMIT}0/datasets/example/a.csv",
    f"https://raw.githubusercontent.com/DiogoRibeiro7/data/{COMMIT.upper()}/datasets/example/a.csv",
    f"https://raw.githubusercontent.com/DiogoRibeiro7/data/%30{COMMIT[1:]}/datasets/example/a.csv",
    # Outside datasets/<id>/, or an unsafe segment.
    f"{BASE}/README.md",
    f"{BASE}/datasets/example",
    f"{BASE}/datasets/example/",
    f"{BASE}/datasets/Example/a.csv",
    f"{BASE}/datasets/example_one/a.csv",
    f"{BASE}/datasets/-example/a.csv",
    f"{BASE}/datasets/../a.csv",
    f"{BASE}/datasets/example/../other/a.csv",
    f"{BASE}/datasets/example/%2e%2e/other/a.csv",
    f"{BASE}/datasets/example/raw/%2E%2E/a.csv",
    f"{BASE}/datasets/example/a%2F..%2Fb.csv",
    f"{BASE}/datasets/example/./a.csv",
    f"{BASE}/datasets/example//a.csv",
    f"{BASE}/datasets/example/raw\\a.csv",
    f"{BASE}/datasets/example/raw%5Ca.csv",
    f"{BASE}/datasets/example/c:a.csv",
    f"{BASE}/datasets/example/a%00.csv",
    f"{BASE}/datasets/example/a%0A.csv",
    f"{BASE}/datasets/example/a\t.csv",
    f"{BASE}/datasets/example/a%7F.csv",
    f"{BASE}/datasets/example/a%ff.csv",
    f"{BASE}/datasets/example/a.",
    f"{BASE}/datasets/example/a%20",
    f"{BASE}/datasets/example/CON",
    f"{BASE}/datasets/example/nul.csv",
    f"{BASE}/datasets/example/raw/com1.txt",
    f"{BASE}/datasets/example/LPT9.csv.gz",
    f"{BASE}/datasets/example/a*.csv",
    f"{BASE}/datasets/example/a%3F.csv",
    f"{BASE}/datasets/example/a%22.csv",
    f"{BASE}/datasets/example/a%3C.csv",
    f"{BASE}/datasets/example/a|.csv",
    # A query string or a fragment, even an empty one.
    f"{BASE}/datasets/example/a.csv?token=fake-token",
    f"{BASE}/datasets/example/a.csv?",
    f"{BASE}/datasets/example/a.csv#fake-token",
    f"{BASE}/datasets/example/a.csv#",
    f"{BASE}/datasets/example/a.csv?X-Signature=fake-signature#frag",
    # Not a URL at all.
    "",
    "datasets/example/a.csv",
]


@pytest.mark.parametrize("url", REFUSED_URLS)
def test_anything_but_a_pinned_registry_url_is_refused_without_being_repeated(url: str) -> None:
    with pytest.raises(RegistryRefused) as caught:
        RegistryLocation.from_url(url)
    assert url not in str(caught.value) or not url
    _assert_safe(caught.value)
    assert caught.value.url is None


@pytest.mark.parametrize("value", [None, b"https://raw.githubusercontent.com/", 1])
def test_a_url_must_be_a_string(value: Any) -> None:
    with pytest.raises(RegistryRefused):
        RegistryLocation.from_url(value)


@pytest.mark.parametrize(
    ("commit", "path"),
    [
        ("main", "datasets/example/a.csv"),
        ("latest", "datasets/example/a.csv"),
        (COMMIT[:12], "datasets/example/a.csv"),
        (COMMIT.upper(), "datasets/example/a.csv"),
        (COMMIT, "/datasets/example/a.csv"),
        (COMMIT, "datasets/example"),
        (COMMIT, "data/example/a.csv"),
        (COMMIT, "datasets/example/../../a.csv"),
        (COMMIT, "datasets/example/a.csv?token=fake-token"),
        (COMMIT, "datasets/example/aux.csv"),
        (None, "datasets/example/a.csv"),
        (COMMIT, None),
    ],
)
def test_a_location_refuses_a_ref_or_path_that_is_not_pinned_and_safe(
    commit: Any, path: Any
) -> None:
    with pytest.raises(RegistryRefused):
        RegistryLocation(commit, path)


# Selected files ----------------------------------------------------------------------------


def test_a_file_is_keyed_by_its_content_address() -> None:
    selected = _file()
    assert selected.key == f"sha256/{DIGEST}"
    assert selected.url == f"{BASE}/datasets/example/raw/values.csv"
    assert selected.size_bytes == len(PAYLOAD)


@pytest.mark.parametrize(
    ("sha256", "size"),
    [
        ("latest", 1),
        (DIGEST[:12], 1),
        (DIGEST.upper(), 1),
        (f"sha256:{DIGEST}", 1),
        (DIGEST + "0", 1),
        (None, 1),
        (DIGEST, -1),
        (DIGEST, True),
        (DIGEST, 1.0),
        (DIGEST, "1"),
    ],
)
def test_a_file_needs_a_full_sha256_and_an_exact_size(sha256: Any, size: Any) -> None:
    with pytest.raises(RegistryRefused):
        RegistryFile(RegistryLocation(COMMIT, "datasets/example/a.csv"), sha256, size)


def test_a_file_needs_a_location() -> None:
    with pytest.raises(RegistryRefused):
        RegistryFile(f"{BASE}/datasets/example/a.csv", DIGEST, 1)  # type: ignore[arg-type]


# Reads -------------------------------------------------------------------------------------


def test_a_read_requests_the_pinned_url_once_and_yields_verified_bytes() -> None:
    selected = _file()
    response = _Response(PAYLOAD, url=selected.url, headers={"Content-Length": str(len(PAYLOAD))})
    opener = _Opener(response)
    transport = RegistryTransport([selected], opener=opener, timeout=12.5)
    with transport.open_reader(selected.key) as (size, stream):
        assert size == len(PAYLOAD)
        data = stream.read()
        assert stream.seekable()
    assert data == PAYLOAD and hashlib.sha256(data).hexdigest() == selected.sha256
    assert stream.closed and response.closed
    ((request, timeout),) = opener.calls
    assert request.full_url == selected.url
    assert request.get_method() == "GET"
    assert request.get_header("User-agent") == "data-platform-access"
    assert request.get_header("Accept-encoding") == "identity"
    assert request.data is None
    assert timeout == 12.5


def test_the_transport_has_the_shape_of_a_raw_mirror() -> None:
    """``open_reader(key)`` yields ``(length, stream)``, as the raw resolvers expect."""
    selected = _file()
    transport = RegistryTransport([selected], opener=_Opener(_Response(PAYLOAD, url=selected.url)))
    assert dict(transport.files) == {selected.key: selected}
    assert _read(transport, selected.key) == (len(PAYLOAD), PAYLOAD)
    with pytest.raises(TypeError):
        transport.files[selected.key] = selected  # type: ignore[index]


def test_an_empty_file_is_read_and_verified() -> None:
    selected = _file(payload=b"")
    response = _Response(b"", url=selected.url)
    transport = RegistryTransport([selected], opener=_Opener(response))
    assert _read(transport, selected.key) == (0, b"")
    assert response.reads == [1]


def test_a_large_file_is_verified_in_chunks_before_it_is_handed_on() -> None:
    payload = bytes(range(256)) * 40_000  # about 10 MB: past the in-memory spool
    selected = _file(payload=payload)
    transport = RegistryTransport([selected], opener=_Opener(_Response(payload, url=selected.url)))
    assert _read(transport, selected.key) == (len(payload), payload)


def test_a_key_that_was_not_selected_is_refused_without_a_request() -> None:
    opener = _Opener()
    transport = RegistryTransport([_file()], opener=opener)
    for key in (f"sha256/{'0' * 64}", "datasets/example/raw/values.csv", _file().url, None):
        with pytest.raises(RegistryRefused) as caught, transport.open_reader(key):  # type: ignore[arg-type]
            pass
        assert "datasets" not in str(caught.value)
    assert opener.calls == []


def test_the_size_limit_is_checked_before_any_request() -> None:
    selected = _file()
    opener = _Opener(_Response(PAYLOAD, url=selected.url))
    limited = RegistryTransport([selected], opener=opener, max_bytes=len(PAYLOAD) - 1)
    with pytest.raises(RegistryRefused, match="not requested") as caught:
        _read(limited, selected.key)
    assert caught.value.url == selected.url
    assert opener.calls == []
    exact = RegistryTransport([selected], opener=opener, max_bytes=len(PAYLOAD))
    assert _read(exact, selected.key) == (len(PAYLOAD), PAYLOAD)


def test_the_same_digest_with_two_sizes_is_refused() -> None:
    first = _file()
    second = RegistryFile(first.location, first.sha256, first.size_bytes + 1)
    with pytest.raises(RegistryRefused):
        RegistryTransport([first, second], opener=_Opener())
    with pytest.raises(RegistryRefused):
        RegistryTransport([first, first.location], opener=_Opener())  # type: ignore[list-item]


def test_the_same_bytes_at_two_locations_are_read_from_the_first_and_never_the_second() -> None:
    first = _file("datasets/example/a.csv")
    second = _file("datasets/other/b.csv", commit=OTHER_COMMIT)
    assert first.key == second.key
    failing = _Opener(_http_error(first.url, 404))
    transport = RegistryTransport([first, second], opener=failing)
    assert transport.files[first.key] is first
    with pytest.raises(RegistryUnavailable):
        _read(transport, first.key)
    assert failing.urls == [first.url]


# Redirects ---------------------------------------------------------------------------------


@pytest.mark.parametrize("code", [300, 301, 302, 303, 307, 308])
def test_a_redirect_is_an_error_and_is_neither_followed_nor_retried(code: int) -> None:
    selected = _file()
    opener = _Opener(_http_error(selected.url, code, SIGNED), _Response(PAYLOAD, url=SIGNED))
    transport = RegistryTransport([selected], opener=opener, sleep=_no_sleep)
    with pytest.raises(RegistryUnavailable, match="redirects are refused") as caught:
        _read(transport, selected.key)
    assert caught.value.status == code and caught.value.url == selected.url
    assert opener.urls == [selected.url]
    assert "objects.example.invalid" not in str(caught.value)
    _assert_safe(caught.value)


def test_a_redirect_answer_returned_by_an_opener_is_refused() -> None:
    selected = _file()
    response = _Response(b"", url=selected.url, status=302, headers={"Location": SIGNED})
    opener = _Opener(response)
    with pytest.raises(RegistryUnavailable, match="redirects are refused") as caught:
        _read(RegistryTransport([selected], opener=opener), selected.key)
    assert caught.value.status == 302 and response.closed and response.reads == []
    assert opener.urls == [selected.url]
    _assert_safe(caught.value)


def test_a_response_from_another_url_is_refused() -> None:
    """An opener that followed a redirect returns the target's answer: it is not used."""
    selected = _file()
    response = _Response(PAYLOAD, url=SIGNED)
    with pytest.raises(RegistryUnavailable, match="another URL") as caught:
        _read(RegistryTransport([selected], opener=_Opener(response)), selected.key)
    assert response.reads == [] and response.closed
    _assert_safe(caught.value)


class _Answer(addinfourl):
    def __init__(self, body: bytes, headers: Message, url: str, code: int) -> None:
        super().__init__(io.BytesIO(body), headers, url, code)
        self.msg = "stand-in"


class _StandInHTTPS(BaseHandler):
    """Answers HTTPS requests inside urllib's own opener, ahead of its real HTTPS handler."""

    handler_order = 100

    def __init__(self, code: int, body: bytes, headers: dict[str, str]) -> None:
        self.code = code
        self.body = body
        self.headers = headers
        self.requests: list[str] = []

    def https_open(self, request: Request) -> _Answer:
        self.requests.append(request.full_url)
        headers = Message()
        for name, value in self.headers.items():
            headers[name] = value
        return _Answer(self.body, headers, request.full_url, self.code)


def test_urllib_with_the_registry_opener_reads_a_plain_answer() -> None:
    selected = _file()
    opener = registry.registry_opener()
    https = _StandInHTTPS(200, PAYLOAD, {"Content-Length": str(len(PAYLOAD))})
    opener.add_handler(https)
    transport = RegistryTransport([selected], opener=opener)
    assert _read(transport, selected.key) == (len(PAYLOAD), PAYLOAD)
    assert https.requests == [selected.url]


@pytest.mark.parametrize("code", [301, 302, 303, 307, 308])
def test_urllib_with_the_registry_opener_does_not_follow_a_redirect(code: int) -> None:
    selected = _file()
    opener = registry.registry_opener()
    https = _StandInHTTPS(code, b"", {"Location": SIGNED})
    opener.add_handler(https)
    transport = RegistryTransport([selected], opener=opener, sleep=_no_sleep)
    with pytest.raises(RegistryUnavailable, match="redirects are refused") as caught:
        _read(transport, selected.key)
    assert caught.value.status == code
    assert https.requests == [selected.url]
    _assert_safe(caught.value)


def test_the_default_opener_is_built_on_first_read_and_reaches_only_the_registry_host(
    _offline: NetworkGuard, monkeypatch: pytest.MonkeyPatch
) -> None:
    # No proxy from the environment or the Windows registry: the first host is the registry's.
    monkeypatch.setattr(urllib.request, "getproxies", dict)
    selected = _file()
    transport = RegistryTransport([selected], sleep=_no_sleep)
    assert _offline.blocked == []
    with pytest.raises(NetworkBlocked):
        _read(transport, selected.key)
    assert _offline.blocked == ["resolve 'raw.githubusercontent.com'"]


# Size and digest ---------------------------------------------------------------------------


def _endless(size: int) -> bytes:
    return b"x" * size


def test_more_bytes_than_pinned_fail_after_one_byte_past_the_pin() -> None:
    selected = _file()
    response = _Response(_endless, url=selected.url)
    entered = False
    transport = RegistryTransport([selected], opener=_Opener(response))
    with (
        pytest.raises(RegistryVerificationError, match="more bytes") as caught,
        transport.open_reader(selected.key),
    ):
        entered = True
    assert not entered
    assert response.served == selected.size_bytes + 1
    assert response.closed
    _assert_safe(caught.value)


def test_a_read_that_returns_more_than_asked_fails() -> None:
    selected = _file()
    response = _Response(lambda size: b"x" * (size + 5), url=selected.url)
    with pytest.raises(RegistryVerificationError, match="more bytes"):
        _read(RegistryTransport([selected], opener=_Opener(response)), selected.key)
    assert response.reads == [len(PAYLOAD)]


def test_a_larger_announced_length_fails_before_the_body_is_read() -> None:
    selected = _file()
    response = _Response(
        PAYLOAD + b"extra", url=selected.url, headers={"Content-Length": str(len(PAYLOAD) + 5)}
    )
    with pytest.raises(RegistryVerificationError, match="announced"):
        _read(RegistryTransport([selected], opener=_Opener(response)), selected.key)
    assert response.reads == [] and response.closed


def test_a_smaller_announced_length_fails_before_the_body_is_read() -> None:
    selected = _file()
    response = _Response(PAYLOAD, url=selected.url, headers={"Content-Length": "3"})
    with pytest.raises(RegistryVerificationError, match="announced"):
        _read(RegistryTransport([selected], opener=_Opener(response)), selected.key)
    assert response.reads == []


@pytest.mark.parametrize("length", ["-1", "1e3", "abc", "", "0x10"])
def test_an_unreadable_announced_length_is_refused(length: str) -> None:
    selected = _file()
    response = _Response(PAYLOAD, url=selected.url, headers={"Content-Length": length})
    with pytest.raises(RegistryUnavailable, match="no valid length"):
        _read(RegistryTransport([selected], opener=_Opener(response)), selected.key)


def test_fewer_bytes_than_pinned_fail() -> None:
    selected = _file()
    response = _Response(PAYLOAD[:-1], url=selected.url)
    with pytest.raises(RegistryVerificationError, match="fewer bytes"):
        _read(RegistryTransport([selected], opener=_Opener(response)), selected.key)


def test_other_bytes_of_the_pinned_size_fail_the_digest_and_are_never_handed_on() -> None:
    selected = _file()
    tampered = PAYLOAD.replace(b"2021", b"2022")
    assert len(tampered) == len(PAYLOAD)
    response = _Response(tampered, url=selected.url)
    entered = False
    transport = RegistryTransport([selected], opener=_Opener(response))
    with (
        pytest.raises(RegistryVerificationError, match="SHA-256") as caught,
        transport.open_reader(selected.key),
    ):
        entered = True
    assert not entered
    assert caught.value.url == selected.url
    _assert_safe(caught.value)


@pytest.mark.parametrize("encoding", ["gzip", "br", "deflate"])
def test_an_encoded_body_is_refused(encoding: str) -> None:
    selected = _file()
    response = _Response(PAYLOAD, url=selected.url, headers={"Content-Encoding": encoding})
    with pytest.raises(RegistryUnavailable, match="encoded"):
        _read(RegistryTransport([selected], opener=_Opener(response)), selected.key)
    assert response.reads == []


def test_an_identity_encoding_is_accepted() -> None:
    selected = _file()
    response = _Response(PAYLOAD, url=selected.url, headers={"Content-Encoding": "Identity"})
    assert (
        _read(RegistryTransport([selected], opener=_Opener(response)), selected.key)[1] == PAYLOAD
    )


@pytest.mark.parametrize("status", [201, 204, 206, 304, None, "200"])
def test_only_status_200_is_accepted(status: object) -> None:
    selected = _file()
    response = _Response(PAYLOAD, url=selected.url, status=status)
    with pytest.raises(RegistryUnavailable):
        _read(RegistryTransport([selected], opener=_Opener(response)), selected.key)
    assert response.reads == []


# Failures and the bounded retry ------------------------------------------------------------


def _no_sleep(seconds: float) -> None:
    raise AssertionError(f"unexpected wait of {seconds} s")


class _Sleeps(list[float]):
    def __call__(self, seconds: float) -> None:
        self.append(seconds)


@pytest.mark.parametrize("code", [400, 401, 403, 404, 410, 451])
def test_a_client_error_is_not_retried(code: int) -> None:
    selected = _file()
    opener = _Opener(_http_error(selected.url, code), _Response(PAYLOAD, url=selected.url))
    with pytest.raises(RegistryUnavailable) as caught:
        _read(RegistryTransport([selected], opener=opener, sleep=_no_sleep), selected.key)
    assert caught.value.status == code
    assert opener.urls == [selected.url]
    _assert_safe(caught.value)


@pytest.mark.parametrize(
    "failure",
    [
        _http_error(_file().url, 429),
        _http_error(_file().url, 500),
        _http_error(_file().url, 503),
        URLError("fake-token in a reason"),
        TimeoutError("timed out"),
        ConnectionResetError("reset"),
    ],
    ids=["429", "500", "503", "url-error", "timeout", "reset"],
)
def test_a_transient_failure_is_retried_against_the_same_url(failure: BaseException) -> None:
    selected = _file()
    sleeps = _Sleeps()
    opener = _Opener(failure, _Response(PAYLOAD, url=selected.url))
    transport = RegistryTransport([selected], opener=opener, sleep=sleeps)
    assert _read(transport, selected.key) == (len(PAYLOAD), PAYLOAD)
    assert opener.urls == [selected.url, selected.url]
    assert sleeps == [1.0]


def test_the_retry_is_bounded_and_never_tries_another_location() -> None:
    selected = _file()
    sleeps = _Sleeps()
    opener = _Opener(*(ConnectionRefusedError("refused") for _ in range(4)))
    transport = RegistryTransport([selected], opener=opener, sleep=sleeps)
    with pytest.raises(RegistryUnavailable, match="after 4 attempts") as caught:
        _read(transport, selected.key)
    assert caught.value.status is None
    assert opener.urls == [selected.url] * 4
    assert sleeps == [1.0, 2.0, 4.0]
    _assert_safe(caught.value)


def test_the_last_status_is_reported_after_the_attempts() -> None:
    selected = _file()
    sleeps = _Sleeps()
    opener = _Opener(*(_http_error(selected.url, 502) for _ in range(2)))
    transport = RegistryTransport([selected], opener=opener, attempts=2, sleep=sleeps)
    with pytest.raises(RegistryUnavailable, match="HTTP 502 after 2 attempts") as caught:
        _read(transport, selected.key)
    assert caught.value.status == 502 and sleeps == [1.0]


def test_one_attempt_means_no_retry() -> None:
    selected = _file()
    opener = _Opener(_http_error(selected.url, 503))
    transport = RegistryTransport([selected], opener=opener, attempts=1, sleep=_no_sleep)
    with pytest.raises(RegistryUnavailable, match="after 1 attempts"):
        _read(transport, selected.key)
    assert opener.urls == [selected.url]


def test_a_read_that_fails_part_way_is_not_retried() -> None:
    selected = _file()

    def broken(size: int) -> bytes:
        raise ConnectionResetError("reset with fake-token")

    opener = _Opener(_Response(broken, url=selected.url), _Response(PAYLOAD, url=selected.url))
    with pytest.raises(RegistryUnavailable, match="while reading") as caught:
        _read(RegistryTransport([selected], opener=opener, sleep=_no_sleep), selected.key)
    assert opener.urls == [selected.url]
    _assert_safe(caught.value)


def test_a_failure_is_never_followed_by_another_selected_file() -> None:
    first = _file("datasets/example/a.csv")
    second = _file("datasets/example/b.csv", payload=b"other")
    opener = _Opener(_http_error(first.url, 404), _Response(b"other", url=second.url))
    transport = RegistryTransport([first, second], opener=opener)
    with pytest.raises(RegistryUnavailable):
        _read(transport, first.key)
    assert opener.urls == [first.url]


@pytest.mark.parametrize(
    "settings",
    [
        {"attempts": 0},
        {"attempts": 9},
        {"attempts": True},
        {"attempts": 2.0},
        {"timeout": 0},
        {"timeout": -1.0},
        {"timeout": math.inf},
        {"timeout": math.nan},
        {"timeout": True},
        {"timeout": "60"},
        {"max_bytes": -1},
        {"max_bytes": 1.5},
        {"max_bytes": False},
    ],
)
def test_settings_are_checked(settings: dict[str, Any]) -> None:
    with pytest.raises(RegistryRefused):
        RegistryTransport([_file()], opener=_Opener(), **settings)


def test_the_constants_name_the_registry_and_the_user_agent() -> None:
    assert registry.REPOSITORY == "DiogoRibeiro7/data"
    assert registry.BASE_URL == "https://raw.githubusercontent.com/DiogoRibeiro7/data/"
    assert registry.USER_AGENT == "data-platform-access"
    assert registry.TRANSPORT == "registry"
    assert registry.DEFAULT_ATTEMPTS == 4 <= registry.MAX_ATTEMPTS


def test_the_errors_form_one_family() -> None:
    assert issubclass(RegistryRefused, RegistryError) and issubclass(RegistryRefused, ValueError)
    assert issubclass(RegistryUnavailable, RegistryError)
    assert issubclass(RegistryVerificationError, RegistryError)
    assert not issubclass(RegistryUnavailable, OSError)


# Download arithmetic -----------------------------------------------------------------------


def test_registry_downloads_are_the_destinations_left_after_reuse_cache_and_mirror() -> None:
    report: dict[str, object] = {
        "unique_destinations": 7,
        "workspace_reused": 2,
        "cache_hits": 3,
        "r2_downloads": 0,
        "contracts": [],
    }
    assert registry_downloads(report) == 2
    assert registry_downloads({**report, "r2_downloads": 2}) == 0


_COUNTS: dict[str, object] = {
    "unique_destinations": 4,
    "workspace_reused": 1,
    "cache_hits": 1,
    "r2_downloads": 0,
}


@pytest.mark.parametrize(
    "report",
    [
        {key: value for key, value in _COUNTS.items() if key != "unique_destinations"},
        {**_COUNTS, "workspace_reused": True},
        {**_COUNTS, "cache_hits": -1},
        {**_COUNTS, "r2_downloads": 1.0},
        {**_COUNTS, "cache_hits": 4},
    ],
)
def test_registry_downloads_need_consistent_counts(report: dict[str, object]) -> None:
    assert registry_downloads(_COUNTS) == 2
    with pytest.raises(ValueError):
        registry_downloads(report)
