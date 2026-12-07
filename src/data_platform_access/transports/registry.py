"""The public registry at pinned commits, as a read-only raw-file transport.

The registry is the public repository ``DiogoRibeiro7/data``. A file is read from
``https://raw.githubusercontent.com/DiogoRibeiro7/data/<commit>/datasets/<id>/<path>``, where
the commit is a full 40-character hexadecimal SHA, never a branch or a tag, and only when the
file was selected in advance with the SHA-256 and the size its bytes must have. No other host,
repository, ref or URL form is accepted: a location is checked when it is built, and every
request goes to the canonical URL the location gives.

A read is one ``GET`` of that URL, with the ``data-platform-access`` User-Agent and no content
encoding. Redirects are refused, never followed. The body is read up to the pinned size and a
byte past it fails the read; the SHA-256 is compared with the pin before anything is handed on,
so a caller only ever sees verified bytes. Connection failures, timeouts and HTTP 429 and 5xx
answers are retried against the same URL a bounded number of times (``attempts``, four by
default, waiting 1, 2 and 4 seconds in between). Nothing else is retried, and no other location
is ever tried: a file has exactly one URL.

``RegistryTransport.open_reader`` has the shape of the raw mirrors (a context manager that
yields the length and a binary stream of the object stored under ``sha256/<digest>``), so the
transport can stand wherever a mirror is read. Errors name the pinned URL, which is public and
has no query or fragment; they never repeat a refused input, a redirect's target or a server's
own message, and they are raised without the underlying exception attached.
"""

from __future__ import annotations

import hashlib
import http.client
import re
import tempfile
import time
from collections.abc import Callable, Iterable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass
from types import MappingProxyType
from typing import IO, Any, BinaryIO, Protocol, cast
from urllib.error import HTTPError
from urllib.parse import quote, unquote
from urllib.request import HTTPRedirectHandler, OpenerDirector, Request, build_opener

REPOSITORY = "DiogoRibeiro7/data"
"""The public registry."""
HOST = "raw.githubusercontent.com"
BASE_URL = f"https://{HOST}/{REPOSITORY}/"
"""Every registry URL starts with this, followed by the commit."""
USER_AGENT = "data-platform-access"
TRANSPORT = "registry"
"""The transport's name in retrieval metadata and materialisation reports."""
DEFAULT_ATTEMPTS = 4
MAX_ATTEMPTS = 8
DEFAULT_TIMEOUT = 60.0
"""Seconds, for connecting and for each read of the socket."""

_COMMIT = re.compile(r"[0-9a-f]{40}")
_DATASET = re.compile(r"[a-z0-9]+(?:-[a-z0-9]+)*")
_SHA256 = re.compile(r"[0-9a-f]{64}")
_DECIMAL = re.compile(r"[0-9]+")
_RESERVED = re.compile(r"CON|PRN|AUX|NUL|COM[1-9]|LPT[1-9]")
_UNSAFE = frozenset('\\:*?"<>|')
_CHUNK = 1024 * 1024
_SPOOL = 8 * 1024 * 1024
"""A verified copy is kept in memory up to this size, and in a temporary file beyond it."""


class RegistryError(Exception):
    """A registry file could not be selected, read or verified.

    The message is safe to show and to log. ``url`` is the pinned URL that was requested, if a
    request was made, and ``status`` the HTTP status that failed it, if there was one.
    """

    def __init__(self, message: str, *, url: str | None = None, status: int | None = None) -> None:
        super().__init__(message)
        self.url = url
        self.status = status


class RegistryRefused(RegistryError, ValueError):
    """A location, pin, selection or setting is not acceptable; nothing was requested."""


class RegistryUnavailable(RegistryError):
    """The pinned URL did not serve the file.

    A redirect, an HTTP error status, a connection failure or timeout (after the bounded
    retries), a read that failed part-way, or a response that is not the plain answer of that
    URL (another final URL, a content encoding, an unreadable ``Content-Length``).
    """


class RegistryVerificationError(RegistryError):
    """The bytes served are not the pinned file: another size or another SHA-256."""


def _unsafe_segment(part: str) -> bool:
    """Whether one path segment is empty, relative, ambiguous or not portable.

    The rules are the lab's for registry paths in raw contracts: no ``.`` or ``..``, no
    trailing dot or space, no control character or character Windows refuses, and no Windows
    device name, whatever the platform.
    """
    return (
        part in {"", ".", ".."}
        or part.endswith((".", " "))
        or any(ord(char) < 32 or ord(char) == 127 or char in _UNSAFE for char in part)
        or _RESERVED.fullmatch(part.split(".", 1)[0].upper()) is not None
    )


@dataclass(frozen=True, slots=True)
class RegistryLocation:
    """A file of the registry at a pinned commit.

    ``path`` is relative to the repository root and not percent-encoded:
    ``datasets/<id>/<file>``, with a dataset ID of lowercase letters and digits in
    hyphen-separated words, and at least one segment after it.
    """

    commit: str
    path: str

    def __post_init__(self) -> None:
        if not isinstance(self.commit, str) or _COMMIT.fullmatch(self.commit) is None:
            raise RegistryRefused(
                "A registry commit must be a full 40-character lowercase hexadecimal SHA."
            )
        parts = self.path.split("/") if isinstance(self.path, str) else []
        if (
            len(parts) < 3
            or parts[0] != "datasets"
            or _DATASET.fullmatch(parts[1]) is None
            or any(_unsafe_segment(part) for part in parts[2:])
        ):
            raise RegistryRefused(
                "A registry path must be datasets/<id>/<file>, with no empty, relative or "
                "unsafe segment."
            )

    @classmethod
    def from_url(cls, url: str) -> RegistryLocation:
        """Read a location from a registry URL, or refuse the URL without repeating it.

        Only ``https://raw.githubusercontent.com/DiogoRibeiro7/data/<commit>/datasets/<id>/...``
        is accepted, exactly so spelled: no other scheme, host, port, user information, owner
        or repository, no query and no fragment (not even an empty one), and no character that
        a URL parser would drop. The commit ends at the first ``/`` and is read as spelled; the
        path after it is decoded once. The location's own ``url`` is the canonical form, which
        is what is requested.
        """
        if not isinstance(url, str) or not url.startswith(BASE_URL) or "?" in url or "#" in url:
            raise RegistryRefused(
                "Only https://raw.githubusercontent.com/DiogoRibeiro7/data/<commit>/datasets/... "
                "URLs without a query or fragment are accepted."
            )
        commit, separator, encoded = url[len(BASE_URL) :].partition("/")
        try:
            path = unquote(encoded, errors="strict")
        except UnicodeDecodeError:
            path = ""
        if not separator or not path:
            raise RegistryRefused("The registry URL has no valid path after its commit.")
        return cls(commit, path)

    @property
    def dataset(self) -> str:
        return self.path.split("/", 2)[1]

    @property
    def url(self) -> str:
        """The canonical URL: the path percent-encoded, with ``/`` kept."""
        return f"{BASE_URL}{self.commit}/{quote(self.path, safe='/')}"


@dataclass(frozen=True, slots=True)
class RegistryFile:
    """A registry file selected for reading, with the identity its bytes must have."""

    location: RegistryLocation
    sha256: str
    size_bytes: int

    def __post_init__(self) -> None:
        if not isinstance(self.location, RegistryLocation):
            raise RegistryRefused("A registry file needs a RegistryLocation.")
        if not isinstance(self.sha256, str) or _SHA256.fullmatch(self.sha256) is None:
            raise RegistryRefused("A registry file needs a full lowercase SHA-256 digest.")
        if type(self.size_bytes) is not int or self.size_bytes < 0:
            raise RegistryRefused("A registry file needs a nonnegative integer size.")

    @property
    def key(self) -> str:
        """The content-addressed key the raw mirrors and caches use for these bytes."""
        return f"sha256/{self.sha256}"

    @property
    def url(self) -> str:
        return self.location.url


class Opener(Protocol):
    """What the transport needs of :class:`urllib.request.OpenerDirector`.

    ``open`` returns a response with ``status``, ``url``, ``headers``, ``read(size)`` and
    ``close()``, or raises :class:`urllib.error.HTTPError` for an error status, as urllib does.
    """

    def open(self, fullurl: Request, data: None = None, timeout: float = ...) -> Any: ...


class _RefuseRedirects(HTTPRedirectHandler):
    """Turn every 3xx answer into an error instead of a second request."""

    def redirect_request(
        self,
        req: Request,
        fp: IO[bytes],
        code: int,
        msg: str,
        headers: Any,
        newurl: str,
    ) -> Request | None:
        # No new request: urllib then raises HTTPError with the 3xx status, which the
        # transport reports without the target.
        return None


def registry_opener() -> OpenerDirector:
    """The opener used when none is given: urllib's defaults, with redirects refused."""
    return build_opener(_RefuseRedirects())


def _retried(status: int | None) -> bool:
    """Whether a failed attempt is retried: a connection failure, 429 or a 5xx status."""
    return status is None or status == 429 or 500 <= status <= 599


class RegistryTransport:
    """Read selected registry files, each from its one pinned URL, verified before use.

    ``files`` selects what may be read. Files are keyed by ``sha256/<digest>``; the same
    bytes selected at several locations are read from the first one, and the same digest
    with two sizes is refused. ``opener`` defaults to :func:`registry_opener`, built on the
    first read; tests give their own so that no network is used. ``max_bytes`` refuses, before
    any request, a file whose pinned size is larger. ``attempts`` bounds the tries of one URL
    (1 to ``MAX_ATTEMPTS``), and ``sleep`` waits between them.
    """

    def __init__(
        self,
        files: Iterable[RegistryFile],
        *,
        opener: Opener | None = None,
        timeout: float = DEFAULT_TIMEOUT,
        attempts: int = DEFAULT_ATTEMPTS,
        max_bytes: int | None = None,
        sleep: Callable[[float], None] = time.sleep,
    ) -> None:
        if (
            isinstance(timeout, bool)
            or not isinstance(timeout, int | float)
            or not 0 < timeout < float("inf")
        ):
            raise RegistryRefused("The timeout must be a positive number of seconds.")
        if type(attempts) is not int or not 1 <= attempts <= MAX_ATTEMPTS:
            raise RegistryRefused(f"Attempts must be an integer from 1 to {MAX_ATTEMPTS}.")
        if max_bytes is not None and (type(max_bytes) is not int or max_bytes < 0):
            raise RegistryRefused("The size limit must be a nonnegative integer.")
        selected: dict[str, RegistryFile] = {}
        for item in files:
            if not isinstance(item, RegistryFile):
                raise RegistryRefused("A transport reads RegistryFile selections only.")
            previous = selected.setdefault(item.key, item)
            if previous.size_bytes != item.size_bytes:
                raise RegistryRefused("Two selections pin the same SHA-256 with different sizes.")
        self._files = MappingProxyType(selected)
        self._opener = opener
        self._timeout = float(timeout)
        self._attempts = attempts
        self._max_bytes = max_bytes
        self._sleep = sleep

    @property
    def files(self) -> Mapping[str, RegistryFile]:
        """The selected files by key; read-only."""
        return self._files

    @contextmanager
    def open_reader(self, key: str) -> Iterator[tuple[int, BinaryIO]]:
        """Yield the pinned size and a stream of the verified bytes stored under ``key``.

        The whole file is read and verified first, into memory or a temporary file that is
        discarded on exit; on any failure nothing is yielded. The stream is positioned at its
        start and holds exactly the pinned bytes.
        """
        selected = self._files.get(key) if isinstance(key, str) else None
        if selected is None:
            raise RegistryRefused("The key names no file selected for this transport.")
        if self._max_bytes is not None and selected.size_bytes > self._max_bytes:
            raise RegistryRefused(
                f"The pinned file has {selected.size_bytes} bytes, more than the "
                f"{self._max_bytes} allowed; it was not requested.",
                url=selected.url,
            )
        with tempfile.SpooledTemporaryFile(max_size=_SPOOL) as copy:
            self._fetch(selected, cast(BinaryIO, copy))
            copy.seek(0)
            yield selected.size_bytes, cast(BinaryIO, copy)

    def _fetch(self, selected: RegistryFile, output: BinaryIO) -> None:
        request = Request(
            selected.url,
            headers={"User-Agent": USER_AGENT, "Accept-Encoding": "identity"},
            method="GET",
        )
        response = self._open(request, selected.url)
        try:
            self._check(response, selected)
            self._copy_verified(response, selected, output)
        finally:
            response.close()

    def _open(self, request: Request, url: str) -> Any:
        """Open the one URL, retrying transient failures; every error is raised bare."""
        if self._opener is None:
            self._opener = registry_opener()
        status: int | None = None
        for attempt in range(self._attempts):
            if attempt:
                self._sleep(float(2 ** (attempt - 1)))
            try:
                return self._opener.open(request, timeout=self._timeout)
            except HTTPError as error:
                status = error.code
                error.close()
            except (OSError, http.client.HTTPException):
                status = None
            # Raised here, after the handler, so that no exception is attached as context.
            if status is not None and 300 <= status <= 399:
                raise RegistryUnavailable(
                    f"The registry answered HTTP {status} for {url}; redirects are refused.",
                    url=url,
                    status=status,
                )
            if not _retried(status):
                raise RegistryUnavailable(
                    f"The registry answered HTTP {status} for {url}.", url=url, status=status
                )
        failure = "a connection failure" if status is None else f"HTTP {status}"
        raise RegistryUnavailable(
            f"The registry did not serve {url}: {failure} after {self._attempts} attempts.",
            url=url,
            status=status,
        )

    @staticmethod
    def _check(response: Any, selected: RegistryFile) -> None:
        """Accept only the plain 200 answer of the pinned URL, announcing the pinned size."""
        url = selected.url
        status = getattr(response, "status", None)
        if type(status) is not int or status != 200:
            shown = status if type(status) is int else None
            redirect = shown is not None and 300 <= shown <= 399
            rule = "redirects are refused" if redirect else "only 200 is accepted"
            raise RegistryUnavailable(
                f"The registry answered HTTP {shown} for {url}; {rule}.", url=url, status=shown
            )
        if getattr(response, "url", None) != url:
            raise RegistryUnavailable(
                f"The response for {url} came from another URL; redirects are refused.", url=url
            )
        headers = response.headers
        encoding = headers.get("Content-Encoding")
        if encoding is not None and str(encoding).strip().lower() != "identity":
            raise RegistryUnavailable(f"The registry encoded {url}; identity was asked.", url=url)
        length = headers.get("Content-Length")
        if length is None:
            return
        if _DECIMAL.fullmatch(str(length).strip()) is None:
            raise RegistryUnavailable(f"The registry sent no valid length for {url}.", url=url)
        if int(str(length).strip()) != selected.size_bytes:
            raise RegistryVerificationError(
                f"The registry announced {int(str(length).strip())} bytes for {url}; "
                f"the pin has {selected.size_bytes}.",
                url=url,
            )

    @staticmethod
    def _read(response: Any, size: int, url: str) -> bytes:
        """Read up to ``size`` bytes; a failed read is not retried (the body is part-read)."""
        chunk: object
        try:
            chunk = response.read(size)
        except (OSError, http.client.HTTPException):
            chunk = None
        if not isinstance(chunk, bytes):
            raise RegistryUnavailable(f"The connection failed while reading {url}.", url=url)
        return chunk

    def _copy_verified(self, response: Any, selected: RegistryFile, output: BinaryIO) -> None:
        """Copy at most the pinned size, then require the end of the body and the digest."""
        url = selected.url
        digest = hashlib.sha256()
        remaining = selected.size_bytes
        while remaining:
            chunk = self._read(response, min(_CHUNK, remaining), url)
            if not chunk:
                raise RegistryVerificationError(
                    f"The registry sent fewer bytes than the {selected.size_bytes} pinned for "
                    f"{url}.",
                    url=url,
                )
            if len(chunk) > remaining:
                break
            digest.update(chunk)
            output.write(chunk)
            remaining -= len(chunk)
        if remaining or self._read(response, 1, url):
            raise RegistryVerificationError(
                f"The registry sent more bytes than the {selected.size_bytes} pinned for {url}.",
                url=url,
            )
        if digest.hexdigest() != selected.sha256:
            raise RegistryVerificationError(f"The SHA-256 of {url} is not the pinned one.", url=url)


def registry_downloads(report: Mapping[str, object]) -> int:
    """The number of files a materialisation report counts as downloaded from the registry.

    ``report`` is the one the raw-contract materialisation gives: every unique destination
    was reused from the workspace, served by the cache, downloaded from the mirror
    (``r2_downloads``) or downloaded from the registry, so the registry's share is what is
    left. Each count must be a nonnegative integer and the remainder nonnegative.
    """
    counts: list[int] = []
    for name in ("unique_destinations", "workspace_reused", "cache_hits", "r2_downloads"):
        value = report.get(name)
        if type(value) is not int or value < 0:
            raise ValueError(f"The report's {name} is not a count.")
        counts.append(value)
    unique, workspace, cache, mirror = counts
    remainder = unique - workspace - cache - mirror
    if remainder < 0:
        raise ValueError("The report counts more reused and cached files than destinations.")
    return remainder
