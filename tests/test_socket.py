"""Tests for IReactorSocket, IReactorTCP, and transport-level concerns.

Includes flow control (AsyncioTransport), IPv4/IPv6 addressing,
connector lifecycle, and error path tests.
"""

import asyncio
import errno
import os
import socket
import tempfile
from typing import Any, cast
from unittest.mock import MagicMock

import pytest
from twisted.internet import error
from twisted.internet.address import IPv4Address, IPv6Address
from twisted.internet.endpoints import HostnameEndpoint
from twisted.internet.error import UnsupportedAddressFamily
from twisted.internet.interfaces import (
    IListeningPort,
    IProducer,
    IReactorSocket,
    IReactorTCP,
    ISSLTransport,
    IUDPTransport,
)
from twisted.internet.protocol import (
    ClientFactory,
    DatagramProtocol,
    Protocol,
    ServerFactory,
)
from twisted.python import context, log
from twisted.python.log import ILogContext
from twisted.trial.unittest import TestCase
from zope.interface import implementer

from txasyncio._connectors import TCPConnector
from txasyncio._protocols import AsyncioProtocol, AsyncioSSLProtocol
from txasyncio._transports import AsyncioSSLTransport, AsyncioTransport
from txasyncio.asyncioreactor import AsyncioReactor


class TestInterfaceCompliance:
    def test_provides_itcp(self, reactor: AsyncioReactor) -> None:
        assert IReactorTCP.providedBy(reactor)

    def test_provides_isocket(self, reactor: AsyncioReactor) -> None:
        assert IReactorSocket.providedBy(reactor)


class TestReactorSocket:
    def test_adoptStreamPort_basic(self, reactor: AsyncioReactor) -> None:
        port_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        port_sock.bind(("127.0.0.1", 0))
        port_sock.listen(1)
        port_sock.setblocking(False)
        try:
            port = reactor.adoptStreamPort(
                port_sock.fileno(), port_sock.family, ServerFactory()
            )
            assert IListeningPort.providedBy(port)
            port.stopListening()
        finally:
            port_sock.close()

    def test_adoptStreamPort_invalid_fd(self, reactor: AsyncioReactor) -> None:
        with pytest.raises(socket.error):
            reactor.adoptStreamPort(-1, socket.AF_INET, ServerFactory())

    def test_adoptStreamPort_unsupported_family(self, reactor: AsyncioReactor) -> None:
        port_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        port_sock.bind(("127.0.0.1", 0))
        port_sock.listen(1)
        port_sock.setblocking(False)
        try:
            with pytest.raises(UnsupportedAddressFamily):
                reactor.adoptStreamPort(
                    port_sock.fileno(),
                    cast(socket.AddressFamily, 2**16 + 7),
                    ServerFactory(),
                )
        finally:
            port_sock.close()

    def test_adoptStreamConnection_unsupported_family(
        self, reactor: AsyncioReactor
    ) -> None:
        sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        try:
            with pytest.raises(UnsupportedAddressFamily):
                reactor.adoptStreamConnection(
                    sock.fileno(),
                    cast(socket.AddressFamily, 2**16 + 7),
                    ServerFactory(),
                )
        finally:
            sock.close()

    def test_adoptDatagramPort_basic(self, reactor: AsyncioReactor) -> None:
        port_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        port_sock.bind(("127.0.0.1", 0))
        port_sock.setblocking(False)
        try:
            port = reactor.adoptDatagramPort(
                port_sock.fileno(), port_sock.family, DatagramProtocol()
            )
            assert IListeningPort.providedBy(port)
            assert IUDPTransport.providedBy(port)
            port.stopListening()
        finally:
            port_sock.close()

    def test_adoptDatagramPort_invalid_fd(self, reactor: AsyncioReactor) -> None:
        with pytest.raises(socket.error):
            reactor.adoptDatagramPort(-1, socket.AF_INET, DatagramProtocol())

    def test_adoptDatagramPort_unsupported_family(
        self, reactor: AsyncioReactor
    ) -> None:
        port_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        port_sock.bind(("127.0.0.1", 0))
        port_sock.setblocking(False)
        try:
            with pytest.raises(UnsupportedAddressFamily):
                reactor.adoptDatagramPort(
                    port_sock.fileno(),
                    cast(socket.AddressFamily, 2**16 + 7),
                    DatagramProtocol(),
                )
        finally:
            port_sock.close()

    def test_adoptDatagramPort_stopOnlyCloses(self, reactor: AsyncioReactor) -> None:
        port_sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
        port_sock.bind(("127.0.0.1", 0))
        port_sock.setblocking(False)
        try:
            port = reactor.adoptDatagramPort(
                port_sock.fileno(), port_sock.family, DatagramProtocol()
            )
            port.stopListening()
            exc = pytest.raises(socket.error, port_sock.recvfrom, 1)
            assert exc.value.args[0] == errno.EAGAIN
        finally:
            port_sock.close()

    def test_adoptStreamPort_unix_logs_unix_port_type(
        self, reactor: AsyncioReactor
    ) -> None:
        # macOS caps AF_UNIX paths at 104 bytes, so avoid pytest's long
        # tmp_path directory.
        path = os.path.join(
            tempfile.gettempdir(), f"txasyncio-adopt-{os.getpid()}.sock"
        )
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_STREAM)
        sock.bind(path)
        sock.listen(1)
        events: list[dict[str, Any]] = []
        log.addObserver(events.append)
        try:
            port = reactor.adoptStreamPort(
                sock.fileno(), socket.AF_UNIX, ServerFactory()
            )
            port.stopListening()
        finally:
            log.removeObserver(events.append)
            sock.close()
            try:
                os.unlink(path)
            except FileNotFoundError:
                # asyncio's server close already removed the socket file.
                pass

        assert any("(UNIX Port" in str(event.get("message")) for event in events)


class TestCannotListenError:
    def test_listenTCP_oserror(
        self, reactor: AsyncioReactor, loop: asyncio.AbstractEventLoop
    ) -> None:
        async def _raise(*args: Any, **kwargs: Any) -> None:
            raise OSError("Address already in use")

        loop.create_server = _raise  # type: ignore[method-assign,assignment]
        with pytest.raises(error.CannotListenError, match="Address already in use"):
            reactor.listenTCP(0, MagicMock())

    def test_listenTCP_permission_error(
        self, reactor: AsyncioReactor, loop: asyncio.AbstractEventLoop
    ) -> None:
        async def _raise(*args: Any, **kwargs: Any) -> None:
            raise PermissionError("Permission denied")

        loop.create_server = _raise  # type: ignore[method-assign,assignment]
        with pytest.raises(error.CannotListenError, match="Permission denied"):
            reactor.listenTCP(0, MagicMock())

    def test_listenTCP_generic_exception_propagates(
        self, reactor: AsyncioReactor, loop: asyncio.AbstractEventLoop
    ) -> None:
        async def _raise(*args: Any, **kwargs: Any) -> None:
            raise RuntimeError("Something else")

        loop.create_server = _raise  # type: ignore[method-assign,assignment]
        with pytest.raises(RuntimeError, match="Something else"):
            reactor.listenTCP(0, MagicMock())

    def test_listenTCP_timeout_propagates(
        self, reactor: AsyncioReactor, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        def _raise(coroutine: Any, *args: Any, **kwargs: Any) -> Any:
            coroutine.close()
            raise TimeoutError("coroutine timed out")

        monkeypatch.setattr("txasyncio.asyncioreactor.run_coroutine_sync", _raise)
        with pytest.raises(TimeoutError, match="coroutine timed out"):
            reactor.listenTCP(0, ServerFactory())

    def test_listenUNIX_timeout_propagates(
        self, reactor: AsyncioReactor, monkeypatch: pytest.MonkeyPatch, tmp_path: Any
    ) -> None:
        def _raise(coroutine: Any, *args: Any, **kwargs: Any) -> Any:
            coroutine.close()
            raise TimeoutError("coroutine timed out")

        monkeypatch.setattr("txasyncio.asyncioreactor.run_coroutine_sync", _raise)
        with pytest.raises(TimeoutError, match="coroutine timed out"):
            reactor.listenUNIX(str(tmp_path / "timeout.sock"), ServerFactory())


class TestFlowControl:
    def test_registerProducer_sets_producer(self) -> None:
        mock_transport = MagicMock(spec=asyncio.ReadTransport)
        at = AsyncioTransport(mock_transport)
        producer = MagicMock()
        at.registerProducer(producer, streaming=True)
        assert at._producer is producer
        assert at._streamingProducer is True

    def test_registerProducer_non_streaming_calls_resume(self) -> None:
        mock_transport = MagicMock(spec=asyncio.ReadTransport)
        at = AsyncioTransport(mock_transport)
        producer = MagicMock()
        at.registerProducer(producer, streaming=False)
        assert at._producer is producer
        producer.resumeProducing.assert_called_once()

    def test_registerProducer_rejects_double(self) -> None:
        mock_transport = MagicMock(spec=asyncio.ReadTransport)
        at = AsyncioTransport(mock_transport)
        at.registerProducer(MagicMock(), streaming=True)
        with pytest.raises(RuntimeError, match="Cannot register"):
            at.registerProducer(MagicMock(), streaming=True)

    def test_unregisterProducer(self) -> None:
        mock_transport = MagicMock(spec=asyncio.ReadTransport)
        at = AsyncioTransport(mock_transport)
        at.registerProducer(MagicMock(), streaming=True)
        at.unregisterProducer()
        assert at._producer is None

    def test_pauseProducing(self) -> None:
        mock_transport = MagicMock(spec=asyncio.ReadTransport)
        at = AsyncioTransport(mock_transport)
        at.pauseProducing()
        mock_transport.pause_reading.assert_called_once()

    def test_resumeProducing(self) -> None:
        mock_transport = MagicMock(spec=asyncio.ReadTransport)
        at = AsyncioTransport(mock_transport)
        at.resumeProducing()
        mock_transport.resume_reading.assert_called_once()

    def test_stopProducing_calls_producer(self) -> None:
        mock_transport = MagicMock(spec=asyncio.ReadTransport)
        at = AsyncioTransport(mock_transport)
        producer = MagicMock()
        at.registerProducer(producer, streaming=True)
        at.stopProducing()
        producer.stopProducing.assert_called_once()
        assert at._producer is None

    def test_pauseProducer_delegates_to_producer(self) -> None:
        mock_transport = MagicMock(spec=asyncio.ReadTransport)
        at = AsyncioTransport(mock_transport)
        producer = MagicMock()
        at.registerProducer(producer, streaming=True)
        at.pauseProducer()
        producer.pauseProducing.assert_called_once()

    def test_pauseProducer_noop_without_producer(self) -> None:
        mock_transport = MagicMock(spec=asyncio.ReadTransport)
        at = AsyncioTransport(mock_transport)
        at.pauseProducer()

    def test_resumeProducer_delegates_to_producer(self) -> None:
        mock_transport = MagicMock(spec=asyncio.ReadTransport)
        at = AsyncioTransport(mock_transport)
        producer = MagicMock()
        at.registerProducer(producer, streaming=True)
        at.resumeProducer()
        producer.resumeProducing.assert_called_once()

    def test_resumeProducer_noop_without_producer(self) -> None:
        mock_transport = MagicMock(spec=asyncio.ReadTransport)
        at = AsyncioTransport(mock_transport)
        at.resumeProducer()

    def test_pause_writing_delegates_to_producer(self) -> None:
        mock_transport = MagicMock(spec=asyncio.ReadTransport)
        at = AsyncioTransport(mock_transport)
        producer = MagicMock()
        at.registerProducer(producer, streaming=True)

        mock_twisted_proto = MagicMock()
        wrapper = AsyncioProtocol(mock_twisted_proto)
        wrapper._transport = at

        wrapper.pause_writing()
        producer.pauseProducing.assert_called_once()

    def test_resume_writing_delegates_to_producer(self) -> None:
        mock_transport = MagicMock(spec=asyncio.ReadTransport)
        loop = asyncio.new_event_loop()
        try:
            at = AsyncioTransport(mock_transport, loop)
            producer = MagicMock()
            at.registerProducer(producer, streaming=True)

            mock_twisted_proto = MagicMock()
            wrapper = AsyncioProtocol(mock_twisted_proto)
            wrapper._transport = at

            wrapper.resume_writing()
            # resume_writing() defers the callback so a producer that aborts
            # the connection here cannot make asyncio schedule connection_lost
            # twice.
            producer.resumeProducing.assert_not_called()
            loop.run_until_complete(asyncio.sleep(0))
            producer.resumeProducing.assert_called_once()
        finally:
            loop.close()

    def test_connection_lost_stops_producer(self) -> None:
        mock_transport = MagicMock(spec=asyncio.ReadTransport)
        at = AsyncioTransport(mock_transport)
        producer = MagicMock()
        at.registerProducer(producer, streaming=True)

        mock_twisted_proto = MagicMock()
        wrapper = AsyncioProtocol(mock_twisted_proto)
        wrapper._transport = at

        wrapper.connection_lost(None)
        producer.stopProducing.assert_called_once()
        assert at._producer is None

    def test_abortConnection_aborts_transport(self) -> None:
        mock_transport = MagicMock(spec=["abort", "close", "get_extra_info"])
        mock_transport.get_extra_info.return_value = None
        at = AsyncioTransport(mock_transport)
        at.registerProducer(MagicMock(), streaming=True)
        at.abortConnection()
        mock_transport.abort.assert_called_once()
        mock_transport.close.assert_not_called()
        assert at.disconnecting is True
        assert at._producer is None

    def test_abortConnection_is_idempotent(self) -> None:
        mock_transport = MagicMock(spec=["abort", "close", "get_extra_info"])
        mock_transport.get_extra_info.return_value = None
        at = AsyncioTransport(mock_transport)
        at.abortConnection()
        at.abortConnection()
        mock_transport.abort.assert_called_once()

    def test_loseWriteConnection_closes_transport(self) -> None:
        mock_transport = MagicMock(spec=["close"])
        at = AsyncioTransport(mock_transport)
        at.loseWriteConnection()
        mock_transport.close.assert_called_once()

    def test_getTcpNoDelay_default(self) -> None:
        mock_transport = MagicMock()
        mock_transport.get_extra_info.return_value = None
        at = AsyncioTransport(mock_transport)
        assert at.getTcpNoDelay() is False

    def test_setTcpNoDelay_no_socket(self) -> None:
        mock_transport = MagicMock()
        mock_transport.get_extra_info.return_value = None
        at = AsyncioTransport(mock_transport)
        at.setTcpNoDelay(True)

    def test_getTcpNoDelay_with_socket(self) -> None:
        real_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        mock_transport = MagicMock()
        mock_transport.get_extra_info.return_value = real_sock
        try:
            at = AsyncioTransport(mock_transport)
            at.setTcpNoDelay(True)
            assert at.getTcpNoDelay() is True
            at.setTcpNoDelay(False)
            assert at.getTcpNoDelay() is False
        finally:
            real_sock.close()


class TestIPv6TransportAddresses:
    def test_getPeer_ipv6(self) -> None:
        mock_transport = MagicMock()
        mock_transport.get_extra_info.side_effect = lambda key: {
            "peername": ("::1", 443, 0, 0),
        }.get(key)
        transport = AsyncioTransport(mock_transport)
        addr = transport.getPeer()
        assert isinstance(addr, IPv6Address)
        assert addr.host == "::1"
        assert addr.port == 443

    def test_getHost_ipv6(self) -> None:
        mock_transport = MagicMock()
        mock_transport.get_extra_info.side_effect = lambda key: {
            "sockname": ("::1", 8080, 0, 0),
        }.get(key)
        transport = AsyncioTransport(mock_transport)
        addr = transport.getHost()
        assert isinstance(addr, IPv6Address)
        assert addr.host == "::1"
        assert addr.port == 8080

    def test_getPeer_ipv4_with_ipv6_tuple(self) -> None:
        mock_transport = MagicMock()
        mock_transport.get_extra_info.side_effect = lambda key: {
            "peername": ("192.168.1.1", 443),
        }.get(key)
        transport = AsyncioTransport(mock_transport)
        addr = transport.getPeer()
        assert isinstance(addr, IPv4Address)
        assert addr.host == "192.168.1.1"
        assert addr.port == 443

    def test_getPeer_none(self) -> None:
        mock_transport = MagicMock()
        mock_transport.get_extra_info.return_value = None
        transport = AsyncioTransport(mock_transport)
        addr = transport.getPeer()
        assert isinstance(addr, IPv4Address)
        assert addr.host == ""


class TestIPv6Support:
    def test_listenTCP_ipv6(self, reactor: AsyncioReactor) -> None:
        pf = ServerFactory()
        pf.protocol = Protocol
        port = reactor.listenTCP(0, pf, interface="::1")
        host = port.getHost()
        assert isinstance(host, IPv6Address)
        assert host.host == "::1"
        assert host.port > 0
        port.stopListening()

    def test_listenTCP_ipv6_connect(self, reactor: AsyncioReactor) -> None:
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
        port = reactor.listenTCP(0, pf, interface="::1")
        server_host = port.getHost()
        assert isinstance(server_host, IPv6Address)

        def start() -> None:
            cf = ClientFactory()
            cf.protocol = ClientProto
            endpoint = HostnameEndpoint(reactor, "::1", server_host.port)
            endpoint.connect(cf)

        reactor.callWhenRunning(start)
        reactor.run(installSignalHandlers=False)
        port.stopListening()

        assert len(server_connected) == 1
        assert server_data == [b"ping"]
        assert client_data == [b"pong"]

    def test_listenUDP_ipv6(self, reactor: AsyncioReactor) -> None:

        port = reactor.listenUDP(0, DatagramProtocol(), interface="::1")
        host = port.getHost()
        assert isinstance(host, IPv6Address)
        assert host.host == "::1"
        port.stopListening()

    def test_connectTCP_ipv6(self, reactor: AsyncioReactor) -> None:
        server_connected: list[bool] = []

        class ServerProto(Protocol):
            def connectionMade(self) -> None:
                server_connected.append(True)
                reactor.crash()

        pf = ServerFactory()
        pf.protocol = ServerProto
        port = reactor.listenTCP(0, pf, interface="::1")
        server_host = port.getHost()
        assert isinstance(server_host, IPv6Address)

        def start() -> None:
            cf = ClientFactory()
            cf.protocol = Protocol
            reactor.connectTCP("::1", server_host.port, cf)

        reactor.callWhenRunning(start)
        reactor.run(installSignalHandlers=False)
        port.stopListening()
        assert len(server_connected) == 1

    def test_no_pending_tasks_after_run_returns(
        self, reactor: AsyncioReactor, loop: asyncio.AbstractEventLoop
    ) -> None:
        # Stopping the reactor mid-connection (from a protocol callback)
        # must not abandon asyncio tasks.  Left pending, they are destroyed
        # with a "Task was destroyed but it is pending!" warning when the
        # loop later closes.
        connected: list[bool] = []

        class ServerProto(Protocol):
            def connectionMade(self) -> None:
                connected.append(True)
                reactor.crash()

        pf = ServerFactory()
        pf.protocol = ServerProto
        port = reactor.listenTCP(0, pf, interface="::1")
        server_host = port.getHost()
        assert isinstance(server_host, IPv6Address)

        def start() -> None:
            cf = ClientFactory()
            cf.protocol = Protocol
            reactor.connectTCP("::1", server_host.port, cf)

        reactor.callWhenRunning(start)
        reactor.run(installSignalHandlers=False)
        port.stopListening()

        assert connected == [True]
        assert asyncio.all_tasks(loop) == set()


class TestDualStackSupport:
    @pytest.mark.parametrize(
        "client_addr",
        [
            pytest.param("127.0.0.1", id="ipv4"),
            pytest.param("::1", id="ipv6"),
        ],
    )
    def test_listenTCP_dualstack_accepts(
        self, reactor: AsyncioReactor, client_addr: str
    ) -> None:
        connected: list[bool] = []

        class ServerProto(Protocol):
            def connectionMade(self) -> None:
                connected.append(True)
                reactor.crash()

        pf = ServerFactory()
        pf.protocol = ServerProto
        port = reactor.listenTCP(0, pf, interface="::")
        server_port = cast(IPv6Address, port.getHost()).port

        def start() -> None:
            cf = ClientFactory()
            cf.protocol = Protocol
            reactor.connectTCP(client_addr, server_port, cf)

        reactor.callWhenRunning(start)
        reactor.run(installSignalHandlers=False)
        port.stopListening()

        assert len(connected) == 1

    @pytest.mark.parametrize(
        "client_addr",
        [
            pytest.param("127.0.0.1", id="ipv4"),
            pytest.param("::1", id="ipv6"),
        ],
    )
    def test_listenUDP_dualstack_receives(
        self, reactor: AsyncioReactor, client_addr: str
    ) -> None:
        received: list[tuple[bytes, object]] = []

        class ServerProtocol(DatagramProtocol):
            def datagramReceived(self, datagram: bytes, addr: object) -> None:
                received.append((datagram, addr))
                reactor.crash()

        port = reactor.listenUDP(0, ServerProtocol(), interface="::")
        server_host = cast(IPv6Address, port.getHost())
        server_port = server_host.port

        def send() -> None:
            sock = socket.socket(
                socket.AF_INET6 if ":" in client_addr else socket.AF_INET,
                socket.SOCK_DGRAM,
            )
            try:
                sock.sendto(b"hello", (client_addr, server_port))
            finally:
                sock.close()

        reactor.callWhenRunning(send)
        reactor.run(installSignalHandlers=False)
        port.stopListening()

        assert len(received) == 1
        assert received[0][0] == b"hello"


class _TestFactory(ClientFactory):
    protocol = Protocol
    _called_connector: object = None

    def startedConnecting(self, connector: object) -> None:
        self._called_connector = connector


class TestConnector:
    def test_connect_calls_startedConnecting(self) -> None:
        reactor = AsyncioReactor()
        factory = _TestFactory()

        connector = TCPConnector(
            IPv4Address("TCP", "localhost", 9999),
            factory,
            timeout=2,
            loop=reactor._loop,
        )
        connector.connect()

        assert connector is factory._called_connector

        reactor._loop.stop()


class TestSSLTransport:
    def test_ssl_transport_provides_issltransport(self) -> None:
        mock_transport = MagicMock()
        mock_transport.get_extra_info.side_effect = lambda key: {
            "ssl_object": object(),
            "peercert": b"certdata",
        }.get(key)
        ssl_transport = AsyncioSSLTransport(mock_transport)
        assert ISSLTransport.providedBy(ssl_transport)

    def test_plain_transport_does_not_provide_issltransport(self) -> None:
        mock_transport = MagicMock()
        mock_transport.get_extra_info.side_effect = lambda key: {}
        plain_transport = AsyncioTransport(mock_transport)
        assert not ISSLTransport.providedBy(plain_transport)

    def test_getPeerCertificate_returns_peercert(self) -> None:

        expected_cert = b"certdata"
        mock_transport = MagicMock()
        mock_transport.get_extra_info.side_effect = lambda key: {
            "ssl_object": object(),
            "peercert": expected_cert,
        }.get(key)
        ssl_transport = AsyncioSSLTransport(mock_transport)
        assert ssl_transport.getPeerCertificate() == expected_cert

    def test_getPeerCertificate_no_peercert(self) -> None:
        mock_transport = MagicMock()
        mock_transport.get_extra_info.side_effect = lambda key: {
            "ssl_object": object()
        }.get(key)
        ssl_transport = AsyncioSSLTransport(mock_transport)
        assert ssl_transport.getPeerCertificate() is None

    def test_connection_made_uses_ssl_transport_when_ssl(self) -> None:
        mock_twisted_proto = MagicMock()
        wrapper = AsyncioSSLProtocol(mock_twisted_proto)
        asyncio_transport = MagicMock()
        asyncio_transport.get_extra_info.side_effect = lambda key: {
            "ssl_object": object()
        }.get(key)
        wrapper.connection_made(asyncio_transport)
        assert isinstance(wrapper._transport, AsyncioSSLTransport)

    def test_connection_made_uses_plain_transport_when_not_ssl(self) -> None:
        mock_twisted_proto = MagicMock()
        wrapper = AsyncioProtocol(mock_twisted_proto)
        asyncio_transport = MagicMock()
        asyncio_transport.get_extra_info.return_value = None
        wrapper.connection_made(asyncio_transport)
        assert isinstance(wrapper._transport, AsyncioTransport)
        assert not ISSLTransport.providedBy(wrapper._transport)


class TestProducerConsumer:
    def test_non_streaming_producer_receives_repeated_resume(
        self, reactor: AsyncioReactor
    ) -> None:
        asyncio_transport = MagicMock(spec=asyncio.WriteTransport)
        asyncio_transport.get_extra_info.return_value = None

        tw_transport = AsyncioTransport(asyncio_transport, reactor._loop)

        calls: list[int] = []

        @implementer(IProducer)
        class _Producer:
            def resumeProducing(self) -> None:
                calls.append(len(calls))
                if len(calls) < 3:
                    tw_transport.write(b"chunk")

            def pauseProducing(self) -> None:
                pass

            def stopProducing(self) -> None:
                pass

        producer = _Producer()
        tw_transport.registerProducer(producer, streaming=False)

        async def drain() -> None:
            pass

        reactor._loop.run_until_complete(drain())
        assert len(calls) >= 3, f"Expected >=3 resumeProducing calls, got {len(calls)}"


class TestWriteDataValidation(TestCase):
    """write()/writeSequence() must reject non-bytes, like Twisted's own."""

    def test_write_rejects_str(self) -> None:
        raw = MagicMock()
        at = AsyncioTransport(raw)
        with pytest.raises(TypeError, match="Data must be bytes"):
            at.write("text")  # type: ignore[arg-type]
        raw.write.assert_not_called()

    def test_writeSequence_validates_before_writing(self) -> None:
        raw = MagicMock()
        at = AsyncioTransport(raw)
        with pytest.raises(TypeError, match="Data must be bytes"):
            at.writeSequence([b"ok", "text"])  # type: ignore[list-item]
        # Nothing is written if any element is invalid.
        raw.write.assert_not_called()

    def test_writeSequence_writes_each_chunk(self) -> None:
        raw = MagicMock()
        at = AsyncioTransport(raw)
        at.writeSequence([b"a", b"b"])
        assert [c.args[0] for c in raw.write.call_args_list] == [b"a", b"b"]


class TestConnectionLostReason(TestCase):
    """connectionLost() receives Twisted's standard failure reasons."""

    @staticmethod
    def _make() -> tuple[AsyncioTransport, MagicMock, AsyncioProtocol, MagicMock]:
        raw = MagicMock()
        raw.get_extra_info.return_value = None
        at = AsyncioTransport(raw)
        protocol = MagicMock()
        wrapper = AsyncioProtocol(protocol)
        wrapper._transport = at
        return at, protocol, wrapper, raw

    @staticmethod
    def _reason(protocol: MagicMock) -> Any:
        return protocol.connectionLost.call_args.args[0]

    def test_clean_close_is_connectionDone(self) -> None:
        _at, protocol, wrapper, _raw = self._make()
        wrapper.connection_lost(None)
        assert self._reason(protocol).check(error.ConnectionDone)

    def test_abort_is_connectionAborted(self) -> None:
        at, protocol, wrapper, raw = self._make()
        at.abortConnection()
        raw.abort.assert_called_once()
        wrapper.connection_lost(None)
        assert self._reason(protocol).check(error.ConnectionAborted)

    def test_os_error_is_connectionLost(self) -> None:
        _at, protocol, wrapper, _raw = self._make()
        wrapper.connection_lost(ConnectionResetError())
        assert self._reason(protocol).check(error.ConnectionLost)

    def test_connection_lost_only_notified_once(self) -> None:
        _at, protocol, wrapper, _raw = self._make()
        wrapper.connection_lost(None)
        wrapper.connection_lost(None)
        protocol.connectionLost.assert_called_once()

    def test_dataReceived_exception_is_reported_and_logged(self) -> None:
        _at, protocol, wrapper, raw = self._make()
        protocol.dataReceived.side_effect = ZeroDivisionError("boom")

        events: list[dict[str, Any]] = []
        log.addObserver(events.append)
        try:
            wrapper.data_received(b"data")
        finally:
            log.removeObserver(events.append)

        assert self._reason(protocol).check(ZeroDivisionError)
        assert any(event.get("isError") for event in events)
        raw.abort.assert_called_once()
        # Protocol callback exceptions are logged via log.err(); trial treats
        # unflushed logged errors as test failures.
        self.flushLoggedErrors(ZeroDivisionError)  # type: ignore[no-untyped-call]

    def test_dataReceived_runs_in_protocol_log_context(self) -> None:
        seen: list[str] = []

        class _LoggingProtocol(Protocol):
            def logPrefix(self) -> str:
                return "my-protocol"

            def dataReceived(self, data: bytes) -> None:
                seen.append(context.get(ILogContext)["system"])  # type: ignore[no-untyped-call]

        wrapper = AsyncioProtocol(_LoggingProtocol())
        raw = MagicMock()
        raw.get_extra_info.return_value = None
        wrapper._transport = AsyncioTransport(raw)

        wrapper.data_received(b"data")
        assert seen == ["my-protocol"]
