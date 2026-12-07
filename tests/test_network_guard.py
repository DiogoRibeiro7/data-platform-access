"""The network guard: every connection is blocked unless its host name is allowed.

Allowed connections are made to a listener on the loopback interface, so no test leaves the
machine; ``192.0.2.0/24`` (TEST-NET-1) and ``.invalid`` names are never reachable anyway.
"""

from __future__ import annotations

import http.client
import socket
import threading
import urllib.request
from collections.abc import Iterator
from urllib.error import URLError

import pytest
from support import network_guard as guard_module
from support.network_guard import NetworkBlocked, NetworkGuard, network_guard

no_network = guard_module.no_network
"""The module's fixture, requested by name below."""

UNREACHABLE = ("192.0.2.1", 9)


@pytest.fixture
def listener() -> Iterator[tuple[str, int]]:
    """A loopback TCP listener that answers each connection with b"ok"."""
    server = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    server.bind(("127.0.0.1", 0))
    server.listen()
    server.settimeout(5)

    def serve() -> None:
        while True:
            try:
                connection, _ = server.accept()
            except OSError:
                return
            with connection:
                connection.sendall(b"ok")

    thread = threading.Thread(target=serve, daemon=True)
    thread.start()
    try:
        yield server.getsockname()
    finally:
        server.close()
        thread.join(5)


def _receive(sock: socket.socket) -> bytes:
    with sock:
        sock.settimeout(5)
        return sock.recv(2)


def test_resolution_of_a_name_that_is_not_allowed_is_blocked() -> None:
    with network_guard() as guard:
        with pytest.raises(NetworkBlocked, match=r"example\.invalid"):
            socket.getaddrinfo("example.invalid", 443)
        with pytest.raises(NetworkBlocked):
            socket.gethostbyname("example.invalid")
        with pytest.raises(NetworkBlocked):
            socket.gethostbyname_ex("example.invalid")
        with pytest.raises(NetworkBlocked):
            socket.getaddrinfo(b"example.invalid", 443)
    assert guard.blocked == [
        "resolve 'example.invalid'",
        "resolve 'example.invalid'",
        "resolve 'example.invalid'",
        "resolve b'example.invalid'",
    ]


def test_connections_and_datagrams_to_an_address_that_is_not_allowed_are_blocked() -> None:
    with network_guard() as guard:
        with pytest.raises(NetworkBlocked):
            socket.create_connection(UNREACHABLE, timeout=1)
        with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as tcp:
            with pytest.raises(NetworkBlocked):
                tcp.connect(UNREACHABLE)
            with pytest.raises(NetworkBlocked):
                tcp.connect_ex(UNREACHABLE)
            with pytest.raises(NetworkBlocked):
                tcp.connect("not-an-inet-address")
        with socket.socket(socket.AF_INET, socket.SOCK_DGRAM) as udp:
            with pytest.raises(NetworkBlocked):
                udp.sendto(b"x", UNREACHABLE)
            with pytest.raises(NetworkBlocked):
                udp.sendto(b"x", 0, UNREACHABLE)
    assert len(guard.blocked) == 6
    assert guard.blocked[0] == "resolve '192.0.2.1'"


def test_http_clients_are_blocked_loudly_not_as_a_connection_error() -> None:
    assert not issubclass(NetworkBlocked, OSError)
    with network_guard() as guard:
        with pytest.raises(NetworkBlocked):
            urllib.request.urlopen("https://example.invalid/data.csv", timeout=1)
        connection = http.client.HTTPSConnection("example.invalid", timeout=1)
        with pytest.raises(NetworkBlocked):
            connection.request("GET", "/")
        connection.close()
    assert guard.blocked == ["resolve 'example.invalid'", "resolve 'example.invalid'"]


def test_the_fixture_blocks_everything(no_network: NetworkGuard) -> None:
    assert no_network.allowed_hosts == frozenset()
    with pytest.raises(NetworkBlocked, match="allowed: nothing"):
        socket.create_connection(("localhost", 9), timeout=1)
    assert no_network.blocked == ["resolve 'localhost'"]


def test_an_allowed_address_is_reached(listener: tuple[str, int]) -> None:
    with network_guard(["127.0.0.1"]) as guard:
        assert _receive(socket.create_connection(listener, timeout=5)) == b"ok"
    assert guard.blocked == []


def test_an_allowed_name_is_resolved_and_its_addresses_are_reached(
    listener: tuple[str, int],
) -> None:
    _, port = listener
    with network_guard(["LocalHost."]) as guard:
        assert guard.allowed_hosts == frozenset({"localhost"})
        with (
            socket.socket(socket.AF_INET, socket.SOCK_STREAM) as early,
            pytest.raises(NetworkBlocked),
        ):
            early.connect(("127.0.0.1", port))
        infos = socket.getaddrinfo("localhost", port, socket.AF_INET, socket.SOCK_STREAM)
        address = infos[0][4]
        assert address[0] in guard.allowed_addresses
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        sock.connect(address)
        assert _receive(sock) == b"ok"
        with (
            socket.socket(socket.AF_INET, socket.SOCK_STREAM) as other,
            pytest.raises(NetworkBlocked),
        ):
            other.connect(UNREACHABLE)
    assert guard.blocked == [f"connect to ('127.0.0.1', {port})", f"connect to {UNREACHABLE!r}"]


def test_the_guard_restores_the_socket_module_even_after_an_error() -> None:
    originals = (socket.getaddrinfo, socket.gethostbyname, socket.gethostbyname_ex)
    with pytest.raises(RuntimeError, match="inside"), network_guard():
        assert socket.getaddrinfo is not originals[0]
        raise RuntimeError("inside")
    assert (socket.getaddrinfo, socket.gethostbyname, socket.gethostbyname_ex) == originals
    for name in ("connect", "connect_ex", "sendto"):
        assert name not in vars(socket.socket)


def test_guards_nest(listener: tuple[str, int]) -> None:
    with network_guard(["127.0.0.1"]) as outer:
        with network_guard() as inner, pytest.raises(NetworkBlocked):
            socket.create_connection(listener, timeout=5)
        assert inner.blocked and outer.blocked == []
        assert _receive(socket.create_connection(listener, timeout=5)) == b"ok"
    assert "connect" not in vars(socket.socket)


def test_resolving_no_host_allows_no_address() -> None:
    with network_guard() as guard:
        socket.getaddrinfo(None, 9, socket.AF_INET, socket.SOCK_STREAM)
        assert guard.allowed_addresses == set()
        with pytest.raises(NetworkBlocked):
            socket.create_connection(("127.0.0.1", 9), timeout=1)


@pytest.mark.parametrize("hosts", [[""], ["."], [None]])
def test_allowed_hosts_must_be_names(hosts: list[object]) -> None:
    with pytest.raises(ValueError), network_guard(hosts):  # type: ignore[arg-type]
        pass


def test_a_blocked_attempt_is_not_hidden_by_code_that_catches_connection_errors() -> None:
    def fetch() -> str:
        try:
            urllib.request.urlopen("https://example.invalid/", timeout=1)
        except (OSError, URLError):
            return "swallowed"
        return "fetched"

    with network_guard() as guard, pytest.raises(NetworkBlocked):
        fetch()
    assert guard.blocked == ["resolve 'example.invalid'"]
