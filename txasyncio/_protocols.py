import asyncio
from collections.abc import Callable

from twisted.internet.interfaces import (
    IAddress,
    IProtocol,
)
from twisted.internet.protocol import (
    ConnectedDatagramProtocol,
    DatagramProtocol,
    Factory,
)
from twisted.python.failure import Failure

from txasyncio._transports import AsyncioSSLTransport, AsyncioTransport


class NoProtocolError(Exception):
    """Raised when a protocol factory returns None."""


class AsyncioProtocol(asyncio.Protocol):
    """Bridges a Twisted protocol into the asyncio world.

    asyncio calls our ``connection_made`` / ``data_received`` /
    ``connection_lost`` hooks; we forward to the wrapped Twisted protocol.
    """

    transport_class = AsyncioTransport

    def __init__(self, twisted_protocol: IProtocol) -> None:
        self._twisted_protocol = twisted_protocol
        self._transport: AsyncioTransport | None = None

    # asyncio callbacks ---------------------------------------------------

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        loop = getattr(transport, "_loop", None)
        self._transport = self.transport_class(transport, loop)
        self._twisted_protocol.makeConnection(self._transport)

    def data_received(self, data: bytes) -> None:
        self._twisted_protocol.dataReceived(data)

    def connection_lost(self, exc: Exception | None) -> None:
        if self._transport is not None:
            self._transport.stopProducing()
        if exc is None:
            reason = Failure(Exception("Connection closed"))  # type: ignore[no-untyped-call]
        else:
            reason = Failure(exc)  # type: ignore[no-untyped-call]
        self._twisted_protocol.connectionLost(reason)

    def pause_writing(self) -> None:
        """asyncio-initiated write flow control.

        When the write buffer exceeds the high water mark, asyncio calls this;
        we forward to the registered producer's ``pauseProducing`` so it stops
        generating data to write.
        """
        if self._transport is not None:
            self._transport.pauseProducer()

    def resume_writing(self) -> None:
        """asyncio-initiated write flow control.

        When the write buffer drains below the low water mark, asyncio calls
        this; we forward to the registered producer's ``resumeProducing``.
        """
        if self._transport is not None:
            self._transport.resumeProducer()


class AsyncioDatagramProtocol(asyncio.DatagramProtocol):
    """Bridges asyncio's datagram protocol into Twisted's DatagramProtocol world."""

    def __init__(self, twisted_protocol: DatagramProtocol) -> None:
        self._twisted_protocol = twisted_protocol

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        # Twisted's DatagramProtocol.makeConnection is called by UDPListeningPort.startListening
        pass

    def datagram_received(self, data: bytes, addr: tuple[str, int]) -> None:
        self._twisted_protocol.datagramReceived(data, addr)

    def error_received(self, exc: Exception) -> None:
        self._twisted_protocol.connectionRefused()  # type: ignore[no-untyped-call]

    def connection_lost(self, exc: Exception | None) -> None:
        self._twisted_protocol.stopProtocol()  # type: ignore[no-untyped-call]


class AsyncioSSLProtocol(AsyncioProtocol):
    transport_class = AsyncioSSLTransport


class AsyncioConnectedDatagramProtocol(asyncio.DatagramProtocol):
    """Bridges asyncio's datagram protocol into Twisted's ConnectedDatagramProtocol."""

    def __init__(self, twisted_protocol: ConnectedDatagramProtocol) -> None:
        self._twisted_protocol = twisted_protocol

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        # makeConnection is called by UNIXDatagramListeningPort.startListening
        pass

    def datagram_received(self, data: bytes, addr: tuple[str, int] | str) -> None:
        self._twisted_protocol.datagramReceived(data)  # type: ignore[no-untyped-call]

    def error_received(self, exc: Exception) -> None:
        self._twisted_protocol.connectionRefused()  # type: ignore[no-untyped-call]

    def connection_lost(self, exc: Exception | None) -> None:
        self._twisted_protocol.stopProtocol()  # type: ignore[no-untyped-call]


def create_protocol_factory(
    factory: Factory,
    address: IAddress,
    protocol: type[AsyncioProtocol] = AsyncioProtocol,
) -> Callable[[], AsyncioProtocol]:
    def protocol_factory() -> AsyncioProtocol:
        twisted_protocol = factory.buildProtocol(address)
        if twisted_protocol is None:
            raise NoProtocolError("Factory returned None for protocol")
        return protocol(twisted_protocol)

    return protocol_factory
