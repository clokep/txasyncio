"""Tests for IReactorUDP, IReactorUNIX, IReactorUNIXDatagram, IReactorMulticast."""

import asyncio
import os
import socket
import tempfile
from typing import Any, cast
from unittest.mock import MagicMock

import pytest
from twisted.internet import error
from twisted.internet.address import UNIXAddress
from twisted.internet.interfaces import (
    IListeningPort,
    IMulticastTransport,
    IReactorMulticast,
    IReactorUDP,
    IReactorUNIX,
    IReactorUNIXDatagram,
    IUDPTransport,
)
from twisted.internet.protocol import (
    ConnectedDatagramProtocol,
    DatagramProtocol,
)

from txasyncio.asyncioreactor import AsyncioReactor


class TestCannotListenError:
    def test_listenUNIX_oserror(
        self, reactor: AsyncioReactor, loop: asyncio.AbstractEventLoop
    ) -> None:
        async def _raise(*args: Any, **kwargs: Any) -> None:
            raise OSError("Address already in use")

        loop.create_unix_server = _raise  # type: ignore[method-assign,assignment]
        with pytest.raises(error.CannotListenError, match="Address already in use"):
            reactor.listenUNIX("/tmp/test.sock", MagicMock())


class TestInterfaceCompliance:
    def test_provides_iudp(self, reactor: AsyncioReactor) -> None:
        assert IReactorUDP.providedBy(reactor)

    def test_provides_iunix(self, reactor: AsyncioReactor) -> None:
        assert IReactorUNIX.providedBy(reactor)

    def test_provides_iunix_datagram(self, reactor: AsyncioReactor) -> None:
        assert IReactorUNIXDatagram.providedBy(reactor)

    def test_provides_imulticast(self, reactor: AsyncioReactor) -> None:
        assert IReactorMulticast.providedBy(reactor)


class TestReactorUDP:
    def test_listenUDP_basic(self, reactor: AsyncioReactor) -> None:
        port = reactor.listenUDP(0, DatagramProtocol())
        assert IListeningPort.providedBy(port)
        assert IUDPTransport.providedBy(port)
        port.stopListening()

    def test_listenUDP_write(self, reactor: AsyncioReactor) -> None:
        port = cast(IUDPTransport, reactor.listenUDP(0, DatagramProtocol()))
        port.write(b"test", None)
        port.stopListening()


class TestReactorMulticast:
    def test_listenMulticast_basic(self, reactor: AsyncioReactor) -> None:
        port = reactor.listenMulticast(0, DatagramProtocol())
        assert IListeningPort.providedBy(port)
        assert IMulticastTransport.providedBy(port)
        port.stopListening()

    def test_listenMulticast_write(self, reactor: AsyncioReactor) -> None:
        port = reactor.listenMulticast(0, DatagramProtocol())
        port.write(b"test", None)
        port.stopListening()

    def test_listenMulticast_loopback_mode(self, reactor: AsyncioReactor) -> None:
        port = reactor.listenMulticast(0, DatagramProtocol())
        original = port.getLoopbackMode()
        port.setLoopbackMode(not original)
        assert port.getLoopbackMode() == (not original)
        port.setLoopbackMode(original)
        assert port.getLoopbackMode() == original
        port.stopListening()

    def test_listenMulticast_ttl(self, reactor: AsyncioReactor) -> None:
        port = reactor.listenMulticast(0, DatagramProtocol())
        port.setTTL(32)
        assert port.getTTL() == 32
        port.stopListening()

    def test_listenMulticast_interface(self, reactor: AsyncioReactor) -> None:
        port = reactor.listenMulticast(0, DatagramProtocol(), interface="::")
        assert IMulticastTransport.providedBy(port)
        port.stopListening()


class TestReactorUNIXDatagram:
    def test_listenUNIXDatagram_basic(self, reactor: AsyncioReactor) -> None:
        path = tempfile.mktemp(suffix=".sock")
        try:
            port = reactor.listenUNIXDatagram(path, DatagramProtocol())
            assert IListeningPort.providedBy(port)
            host = port.getHost()
            assert isinstance(host, UNIXAddress)
            assert host.name == path.encode()
            port.stopListening()
        finally:
            if os.path.exists(path):
                os.unlink(path)

    def test_listenUNIXDatagram_send_receive(self, reactor: AsyncioReactor) -> None:
        received: list[tuple[bytes, str]] = []

        class TestProtocol(DatagramProtocol):
            def datagramReceived(self, datagram: bytes, addr: str) -> None:
                received.append((datagram, addr))
                reactor.crash()

        path = tempfile.mktemp(suffix=".sock")
        try:
            port = reactor.listenUNIXDatagram(path, TestProtocol())

            def send() -> None:
                sock = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
                try:
                    sock.connect(path)
                    sock.send(b"hello")
                finally:
                    sock.close()

            reactor.callWhenRunning(send)
            reactor.run(installSignalHandlers=False)
            port.stopListening()

            assert len(received) == 1
            assert received[0][0] == b"hello"
        finally:
            if os.path.exists(path):
                os.unlink(path)

    def test_connectUNIXDatagram_send_receive(self, reactor: AsyncioReactor) -> None:
        server_received: list[bytes] = []
        client_received: list[bytes] = []

        class ServerProtocol(DatagramProtocol):
            def datagramReceived(self, datagram: bytes, addr: str) -> None:
                server_received.append(datagram)
                assert self.transport is not None
                self.transport.write(b"pong", addr)  # type: ignore[arg-type]

        class ClientProtocol(ConnectedDatagramProtocol):
            def datagramReceived(self, datagram: bytes, addr: object = None) -> None:
                client_received.append(datagram)
                reactor.crash()

        server_path = tempfile.mktemp(suffix=".sock")
        client_path = tempfile.mktemp(suffix=".sock")

        try:
            server_port = reactor.listenUNIXDatagram(server_path, ServerProtocol())

            def connect_and_send() -> None:
                client_port = cast(
                    IUDPTransport,
                    reactor.connectUNIXDatagram(
                        server_path,
                        ClientProtocol(),
                        bindAddress=client_path,
                    ),
                )
                client_port.write(b"ping", None)

            reactor.callWhenRunning(connect_and_send)
            reactor.run(installSignalHandlers=False)
            server_port.stopListening()

            assert server_received == [b"ping"]
            assert client_received == [b"pong"]
        finally:
            for p in [server_path, client_path]:
                if os.path.exists(p):
                    os.unlink(p)

    def test_listenUNIXDatagram_cannot_listen(
        self, reactor: AsyncioReactor, loop: asyncio.AbstractEventLoop
    ) -> None:
        path = tempfile.mktemp(suffix=".sock")
        try:
            original = loop.create_datagram_endpoint

            async def _raise(*args: Any, **kwargs: Any) -> None:
                raise OSError("Address already in use")

            loop.create_datagram_endpoint = _raise  # type: ignore[method-assign,assignment]
            with pytest.raises(error.CannotListenError, match="Address already in use"):
                reactor.listenUNIXDatagram(path, DatagramProtocol())
        finally:
            loop.create_datagram_endpoint = original  # type: ignore[method-assign]
            if os.path.exists(path):
                os.unlink(path)
