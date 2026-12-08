"""Retrieval errors that name the policy and the locations tried, with sanitised messages.

Every error derives from :class:`AccessError`, a :class:`ValueError` like the lab's
``RawDataError`` and ``ResearchDataError``, so an ``except ValueError`` written around the
lab's resolvers still catches it. Each error records the retrieval policy the call ran under
(:attr:`AccessError.policy`) and every location it read or tried, in order
(:attr:`AccessError.locations`), and keeps the lower layer's exception - the lakehouse's,
connectors' or a transport's - as ``__cause__``. Its own message never repeats the cause's
text, only the cause's type.

Messages are sanitised by :func:`sanitise`: URLs keep their scheme, host, port and path but lose
their user information, query string and fragment, a bare query string is dropped, and
credential-like assignments (``token=...``, ``password: ...``, ``Authorization: Bearer ...``)
are masked. A message therefore carries no credential, token, signed URL or query string, even
when a location or a policy name was built from one.
"""

from __future__ import annotations

import re
from collections.abc import Iterable
from typing import Any
from urllib.parse import urlsplit, urlunsplit

MASK = "***"
"""What replaces a masked value."""
_SHOWN = 80
"""The longest caller-supplied value (a policy name, a version) repeated in a message."""
_URL = re.compile(r"[A-Za-z][A-Za-z0-9+.-]*://[^\s'\"<>()\[\]{}]+")
_QUERY = re.compile(r"\?[^\s#]*=[^\s#]*(?:#\S*)?")
_SCHEME_AUTHORIZATION = re.compile(r"(?i)\b(bearer|basic)\s+[A-Za-z0-9._~+/-]+=*")
_ASSIGNMENT = re.compile(
    r"(?i)\b([A-Za-z0-9_.-]*(?:token|secret|passw(?:or)?d|pwd|signature|credential|"
    r"api[_-]?key|access[_-]?key|session|authori[sz]ation)[A-Za-z0-9_.-]*)"
    r"(\s*[=:]\s*)(\"[^\"]*\"|'[^']*'|[^\s,;&]+)"
)


def _strip_url(match: re.Match[str]) -> str:
    """Keep a URL's scheme, host, port and path; drop user information, query and fragment."""
    url = match.group(0)
    try:
        parts = urlsplit(url)
        host = parts.hostname
        port = parts.port
    except ValueError:
        return "<url>"
    netloc = ""
    if host:
        netloc = f"[{host}]" if ":" in host else host
        if port is not None:
            netloc = f"{netloc}:{port}"
    return urlunsplit((parts.scheme, netloc, parts.path, "", ""))


def sanitise(text: str) -> str:
    """Remove credentials, tokens, signed-URL parameters and query strings from ``text``."""
    text = _URL.sub(_strip_url, text)
    text = _QUERY.sub("", text)
    text = _SCHEME_AUTHORIZATION.sub(lambda match: f"{match.group(1)} {MASK}", text)
    return _ASSIGNMENT.sub(lambda match: f"{match.group(1)}{match.group(2)}{MASK}", text)


def _bounded(text: str) -> str:
    text = "".join(char if char.isprintable() else "?" for char in sanitise(text))
    return text if len(text) <= _SHOWN else f"{text[: _SHOWN - 3]}..."


def shown(value: object) -> str:
    """Return a caller-supplied value as a message may show it: its sanitised, bounded repr."""
    return _bounded(repr(value))


def _restore(cls: type[AccessError], args: tuple[Any, ...], state: dict[str, Any]) -> AccessError:
    error = cls.__new__(cls)
    error.args = args
    error.__dict__.update(state)
    return error


class AccessError(ValueError):
    """Base class of every retrieval error: names the policy and the locations tried.

    ``message`` says what failed; the rendered message adds the policy and the locations, as
    ``"<message> (policy: canonical; locations tried: cache <path>, archive <location>)"``.
    Everything is sanitised before it is stored. ``cause``, when given, becomes ``__cause__``,
    as ``raise ... from cause`` would set it.
    """

    reason: str
    """The sanitised description of the failure, without the policy and locations."""
    policy: str | None
    """The policy the call ran under (a :class:`~data_platform_access.policy.Policy` value),
    the unrecognised name a caller gave, or ``None`` when no policy applied."""
    locations: tuple[str, ...]
    """Every location read or tried, in order, sanitised."""

    def __init__(
        self,
        message: str,
        *,
        policy: str | None = None,
        locations: Iterable[str] = (),
        cause: BaseException | None = None,
    ) -> None:
        self.reason = sanitise(message)
        self.policy = None if policy is None else _bounded(str(policy))
        self.locations = tuple(sanitise(str(location)) for location in locations)
        tried = ", ".join(self.locations) or "none"
        policy_name = self.policy or "none"
        super().__init__(f"{self.reason} (policy: {policy_name}; locations tried: {tried})")
        if cause is not None:
            self.__cause__ = cause

    def __reduce__(self) -> tuple[Any, ...]:
        """Pickle by state: the keyword-only constructor cannot be replayed from ``args``."""
        return (_restore, (type(self), self.args, dict(self.__dict__)))


class NotInCache(AccessError):
    """The entry is not in the verified cache, and the policy allows no other location."""


class VerificationFailed(AccessError):
    """Bytes differ from their pinned SHA-256 or size.

    A cached entry that fails stays where it is: it is not deleted, fetched again or
    replaced, and only :meth:`~data_platform_access.cache.Cache.invalidate` removes it.
    """


class PolicyRefused(AccessError):
    """The policy, or a configured limit, does not allow the read; nothing was fetched."""


class PolicyNotSupported(PolicyRefused):
    """The policy is defined but not implemented in this version.

    It is refused, never lowered to a policy that is implemented.
    """


class ResolutionError(AccessError):
    """The pin is malformed, or the one location the policy selected failed.

    No other location is tried after the failure.
    """


class QuotaRefused(PolicyRefused):
    """A provider's quota assessment does not allow the read; nothing was requested.

    The router raises it when every location the policy allows is refused by the threshold
    policy of data-platform-core (85% refuses large reads, 95% refuses non-essential ones;
    unknown usage does not establish capacity for a large read). Nothing raises a quota.
    """


class QueryRefused(AccessError):
    """A federated query was refused: a statement it may not run, or a limit it exceeded.

    :attr:`limit` names the :class:`~data_platform_access.analytics.QueryLimits` field that was
    exceeded (``"max_result_rows"``, ``"timeout_seconds"``...), or is ``None`` when a rule
    refused the statement or DuckDB failed it. The message names the limit or the rule, never
    the SQL text, a file path or a value read.
    """

    limit: str | None
    """The limit that was exceeded, or ``None``."""

    def __init__(
        self,
        message: str,
        *,
        limit: str | None = None,
        policy: str | None = None,
        locations: Iterable[str] = (),
        cause: BaseException | None = None,
    ) -> None:
        super().__init__(message, policy=policy, locations=locations, cause=cause)
        self.limit = limit
