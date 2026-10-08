"""Tests for IReactorPluggableNameResolver and IReactorPluggableResolver.

These interfaces are closely related and tested together as specified.
"""

from typing import cast
from unittest.mock import MagicMock

from twisted.internet import defer
from twisted.internet._resolver import GAIResolver
from twisted.internet.address import IPv4Address
from twisted.internet.base import (  # type: ignore[attr-defined]
    _ComplexResolverSimplifier,
    _SimpleResolverComplexifier,
)
from twisted.internet.defer import Deferred
from twisted.internet.endpoints import HostnameEndpoint
from twisted.internet.interfaces import (
    IReactorPluggableNameResolver,
    IReactorPluggableResolver,
)
from twisted.internet.protocol import ClientFactory, Protocol, ServerFactory

from txasyncio.asyncioreactor import AsyncioReactor


class TestInterfaceCompliance:
    def test_provides_iresolver(self, reactor: AsyncioReactor) -> None:
        assert IReactorPluggableNameResolver.providedBy(reactor)

    def test_provides_ireactorpluggableresolver(self, reactor: AsyncioReactor) -> None:
        assert IReactorPluggableResolver.providedBy(reactor)


class TestNameResolver:
    def test_initial_resolver_is_gai_resolver(self, reactor: AsyncioReactor) -> None:
        assert isinstance(reactor.nameResolver, GAIResolver)

    def test_install_resolver(self, reactor: AsyncioReactor) -> None:
        mock_resolver = MagicMock()
        old = reactor.installNameResolver(mock_resolver)
        assert old is not None
        assert reactor.nameResolver is mock_resolver

    def test_install_resolver_returns_old(self, reactor: AsyncioReactor) -> None:
        first = MagicMock()
        second = MagicMock()
        reactor.installNameResolver(first)
        old = reactor.installNameResolver(second)
        assert old is first
        assert reactor.nameResolver is second


class TestPluggableResolver:
    def test_initial_resolver_is_wrapped_name_resolver(
        self, reactor: AsyncioReactor
    ) -> None:
        assert isinstance(reactor.resolver, _ComplexResolverSimplifier)

    def test_install_resolver(self, reactor: AsyncioReactor) -> None:
        mock_resolver = MagicMock()
        old = reactor.installResolver(mock_resolver)
        assert old is not None
        assert reactor.resolver is mock_resolver

    def test_install_resolver_returns_old(self, reactor: AsyncioReactor) -> None:
        first = MagicMock()
        second = MagicMock()
        reactor.installResolver(first)
        old = reactor.installResolver(second)
        assert old is first
        assert reactor.resolver is second

    def test_install_resolver_updates_nameResolver(
        self, reactor: AsyncioReactor
    ) -> None:
        mock_resolver = MagicMock()
        reactor.installResolver(mock_resolver)
        assert reactor.resolver is mock_resolver
        assert reactor.nameResolver is not None

        assert isinstance(reactor.nameResolver, _SimpleResolverComplexifier)

    def test_install_name_resolver_updates_resolver(
        self, reactor: AsyncioReactor
    ) -> None:
        mock_name_resolver = MagicMock()
        reactor.installNameResolver(mock_name_resolver)
        assert reactor.nameResolver is mock_name_resolver
        assert isinstance(reactor.resolver, _ComplexResolverSimplifier)

    def test_resolve_delegates_to_installed_resolver(
        self, reactor: AsyncioReactor
    ) -> None:
        expected = defer.succeed("1.2.3.4")
        mock_resolver = MagicMock()
        mock_resolver.getHostByName.return_value = expected
        reactor.installResolver(mock_resolver)

        result = reactor.resolve("example.com")
        assert result is expected
        mock_resolver.getHostByName.assert_called_once_with(
            "example.com", (1, 3, 11, 45)
        )

    def test_resolve_skips_resolver_for_ip_literal(
        self, reactor: AsyncioReactor
    ) -> None:
        mock_resolver = MagicMock()
        reactor.installResolver(mock_resolver)

        result = reactor.resolve("127.0.0.1")
        mock_resolver.getHostByName.assert_not_called()
        assert isinstance(result, Deferred)

    def test_resolve_skips_resolver_for_empty(self, reactor: AsyncioReactor) -> None:
        mock_resolver = MagicMock()
        reactor.installResolver(mock_resolver)

        result = reactor.resolve("")
        mock_resolver.getHostByName.assert_not_called()
        assert isinstance(result, Deferred)

    def test_resolve_ip_literal(self, reactor: AsyncioReactor) -> None:
        results: list[str] = []

        def start() -> None:
            d = reactor.resolve("192.168.1.1")
            d.addCallback(lambda ip: results.append(ip))
            d.addCallback(lambda _: reactor.crash())

        reactor.callWhenRunning(start)
        reactor.run(installSignalHandlers=False)
        assert results == ["192.168.1.1"]

    def test_resolve_empty(self, reactor: AsyncioReactor) -> None:
        results: list[str] = []

        def start() -> None:
            d = reactor.resolve("")
            d.addCallback(lambda ip: results.append(ip))
            d.addCallback(lambda _: reactor.crash())

        reactor.callWhenRunning(start)
        reactor.run(installSignalHandlers=False)
        assert results == ["0.0.0.0"]

    def test_resolve_ipv6_literal(self, reactor: AsyncioReactor) -> None:
        results: list[str] = []

        def start() -> None:
            d = reactor.resolve("::1")
            d.addCallback(lambda ip: results.append(ip))
            d.addCallback(lambda _: reactor.crash())

        reactor.callWhenRunning(start)
        reactor.run(installSignalHandlers=False)
        assert results == ["::1"]


class TestHostnameEndpoint:
    """HostnameEndpoint integration tests."""

    def test_connect_ip_literal(self, reactor: AsyncioReactor) -> None:
        server_connected: list[bool] = []
        server_data: list[bytes] = []
        client_data: list[bytes] = []

        class ServerProto(Protocol):
            def connectionMade(self) -> None:
                server_connected.append(True)

            def dataReceived(self, data: bytes) -> None:
                server_data.append(data)
                assert self.transport is not None
                self.transport.write(b"pong")
                self.transport.loseConnection()

        class ClientProto(Protocol):
            def connectionMade(self) -> None:
                assert self.transport is not None
                self.transport.write(b"ping")

            def dataReceived(self, data: bytes) -> None:
                client_data.append(data)
                reactor.crash()

        pf = ServerFactory()
        pf.protocol = ServerProto
        port = reactor.listenTCP(0, pf, interface="127.0.0.1")

        def start() -> None:
            cf = ClientFactory()
            cf.protocol = ClientProto
            endpoint = HostnameEndpoint(
                reactor, "127.0.0.1", cast(IPv4Address, port.getHost()).port
            )
            endpoint.connect(cf)

        reactor.callWhenRunning(start)
        reactor.run(installSignalHandlers=False)
        port.stopListening()

        assert len(server_connected) == 1
        assert server_data == [b"ping"]
        assert client_data == [b"pong"]

    def test_connect_hostname(self, reactor: AsyncioReactor) -> None:
        server_connected: list[bool] = []
        client_data: list[bytes] = []

        class ServerProto(Protocol):
            def connectionMade(self) -> None:
                server_connected.append(True)

            def dataReceived(self, data: bytes) -> None:
                assert self.transport is not None
                self.transport.write(b"pong")
                self.transport.loseConnection()

        class ClientProto(Protocol):
            def connectionMade(self) -> None:
                assert self.transport is not None
                self.transport.write(b"ping")

            def dataReceived(self, data: bytes) -> None:
                client_data.append(data)
                reactor.crash()

        pf = ServerFactory()
        pf.protocol = ServerProto
        port = reactor.listenTCP(0, pf, interface="")

        def start() -> None:
            cf = ClientFactory()
            cf.protocol = ClientProto
            endpoint = HostnameEndpoint(
                reactor, "localhost", cast(IPv4Address, port.getHost()).port
            )
            endpoint.connect(cf)

        reactor.callWhenRunning(start)
        reactor.run(installSignalHandlers=False)
        port.stopListening()

        assert len(server_connected) == 1
        assert client_data == [b"pong"]

    def test_connect_uses_installed_resolver(self, reactor: AsyncioReactor) -> None:
        mock_resolver = MagicMock()
        reactor.installNameResolver(mock_resolver)

        endpoint = HostnameEndpoint(reactor, "example.com", 80)
        cf = ClientFactory()
        cf.protocol = Protocol
        endpoint.connect(cf)

        mock_resolver.resolveHostName.assert_called_once()
        args, _ = mock_resolver.resolveHostName.call_args
        _receiver, hostname = args[0], args[1]
        assert hostname == "example.com"
