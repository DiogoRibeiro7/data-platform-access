"""Block every socket connection except to an allow-list of host names.

``network_guard(allowed_hosts)`` is a context manager, and ``no_network`` a pytest fixture
that applies it with nothing allowed. Inside the guard, name resolution (``getaddrinfo``,
``gethostbyname``, ``gethostbyname_ex``) succeeds only for an allowed name, and a socket may
``connect``, ``connect_ex`` or ``sendto`` only to an allowed name or to an address that an
allowed name resolved to inside the guard (or that is itself listed). Anything else raises
:class:`NetworkBlocked` before the operating system is asked, and is recorded in
``NetworkGuard.blocked``. ``NetworkBlocked`` is not an ``OSError``, so code that retries or
swallows connection errors does not hide it.

The guard patches the :mod:`socket` module and the methods of :class:`socket.socket`, which
``http.client``, ``urllib``, ``ssl`` and ``asyncio`` use; it does not see a C extension that
opens its own sockets. Host names are compared without case and without a trailing dot. The
acceptance tests allow ``raw.githubusercontent.com`` only; the registry transport itself keeps
every request to a pinned URL of that host.
"""

from __future__ import annotations

import ipaddress
import socket
from collections.abc import Iterable, Iterator
from contextlib import contextmanager
from typing import Any

import pytest

_MISSING = object()


class NetworkBlocked(RuntimeError):
    """A test tried to reach a host the network guard does not allow."""


def _name(host: object) -> str | None:
    """A comparable host name, or ``None`` for a host that is not a name or address string."""
    if isinstance(host, bytes):
        host = host.decode("ascii", "replace")
    if not isinstance(host, str):
        return None
    return host.rstrip(".").lower()


def _is_address(host: str) -> bool:
    try:
        ipaddress.ip_address(host.split("%", 1)[0])
    except ValueError:
        return False
    return True


class NetworkGuard:
    """The state of one guard: the allowed names and addresses, and what was blocked."""

    def __init__(self, allowed_hosts: Iterable[str]) -> None:
        names = {_name(host) for host in allowed_hosts}
        if None in names or "" in names:
            raise ValueError("Allowed hosts must be nonempty host names or addresses.")
        self.allowed_hosts: frozenset[str] = frozenset(name for name in names if name)
        self.allowed_addresses: set[str] = {
            name for name in self.allowed_hosts if _is_address(name)
        }
        self.blocked: list[str] = []

    def _refuse(self, what: str) -> NetworkBlocked:
        self.blocked.append(what)
        allowed = ", ".join(sorted(self.allowed_hosts)) or "nothing"
        return NetworkBlocked(f"Network access blocked: {what} (allowed: {allowed}).")

    def check_name(self, host: object, operation: str) -> None:
        name = _name(host)
        if name is None or name not in self.allowed_hosts:
            raise self._refuse(f"{operation} {host!r}")

    def check_address(self, address: object, operation: str) -> None:
        if isinstance(address, tuple) and address:
            host = _name(address[0])
            if host is not None and (
                host in self.allowed_addresses
                or (not _is_address(host) and host in self.allowed_hosts)
            ):
                return
        raise self._refuse(f"{operation} {address!r}")

    def record(self, results: list[Any]) -> list[Any]:
        """Allow the addresses an allowed name resolved to."""
        for result in results:
            sockaddr = result[4]
            if isinstance(sockaddr, tuple) and sockaddr:
                host = _name(sockaddr[0])
                if host is not None:
                    self.allowed_addresses.add(host)
        return results


@contextmanager
def network_guard(allowed_hosts: Iterable[str] = ()) -> Iterator[NetworkGuard]:
    """Block the network except ``allowed_hosts`` for the duration of the block."""
    guard = NetworkGuard(allowed_hosts)
    resolve = socket.getaddrinfo
    by_name = socket.gethostbyname
    by_name_ex = socket.gethostbyname_ex
    connect = socket.socket.connect
    connect_ex = socket.socket.connect_ex
    sendto = socket.socket.sendto

    def getaddrinfo(host: Any, port: Any, *args: Any, **kwargs: Any) -> list[Any]:
        if host is None:  # local addresses, for binding a listener: nothing is allowed
            return resolve(host, port, *args, **kwargs)
        guard.check_name(host, "resolve")
        return guard.record(resolve(host, port, *args, **kwargs))

    def gethostbyname(host: str) -> str:
        guard.check_name(host, "resolve")
        address = by_name(host)
        guard.allowed_addresses.add(address)
        return address

    def gethostbyname_ex(host: str) -> tuple[str, list[str], list[str]]:
        guard.check_name(host, "resolve")
        result = by_name_ex(host)
        guard.allowed_addresses.update(result[2])
        return result

    def guarded_connect(self: socket.socket, address: Any) -> None:
        guard.check_address(address, "connect to")
        connect(self, address)

    def guarded_connect_ex(self: socket.socket, address: Any) -> int:
        guard.check_address(address, "connect to")
        return connect_ex(self, address)

    def guarded_sendto(self: socket.socket, data: Any, *args: Any) -> int:
        guard.check_address(args[-1] if args else None, "send to")
        return sendto(self, data, *args)

    module_patches: dict[str, Any] = {
        "getaddrinfo": getaddrinfo,
        "gethostbyname": gethostbyname,
        "gethostbyname_ex": gethostbyname_ex,
    }
    method_patches: dict[str, Any] = {
        "connect": guarded_connect,
        "connect_ex": guarded_connect_ex,
        "sendto": guarded_sendto,
    }
    saved_module = {name: getattr(socket, name) for name in module_patches}
    saved_methods = {name: vars(socket.socket).get(name, _MISSING) for name in method_patches}
    try:
        for name, value in module_patches.items():
            setattr(socket, name, value)
        for name, value in method_patches.items():
            setattr(socket.socket, name, value)
        yield guard
    finally:
        for name, value in saved_module.items():
            setattr(socket, name, value)
        for name, value in saved_methods.items():
            if value is _MISSING:
                delattr(socket.socket, name)
            else:
                setattr(socket.socket, name, value)


@pytest.fixture
def no_network() -> Iterator[NetworkGuard]:
    """Run the test with every socket connection blocked."""
    with network_guard() as guard:
        yield guard
