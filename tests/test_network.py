"""Tests for IReactorUDP, IReactorUNIX, IReactorUNIXDatagram, IReactorMulticast."""

import asyncio
from typing import Any, cast
from unittest.mock import MagicMock

import pytest
from twisted.internet import error
from twisted.internet.interfaces import (
    IListeningPort,
    IMulticastTransport,
    IReactorMulticast,
    IReactorUDP,
    IReactorUNIX,
    IUDPTransport,
)
from twisted.internet.protocol import (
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
