import asyncio
from collections.abc import Callable

from twisted.internet import error
from twisted.internet.interfaces import (
    IAddress,
    ILoggingContext,
    IProtocol,
)
from twisted.internet.protocol import (
    ConnectedDatagramProtocol,
    DatagramProtocol,
    Factory,
)
from twisted.python import log
from twisted.python.failure import Failure

from txasyncio._helpers import _getLogPrefix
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
        self._lost = False

    # asyncio callbacks ---------------------------------------------------

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        loop = getattr(transport, "_loop", None)
        self._transport = self.transport_class(transport, loop, self._twisted_protocol)
        self._transport._protocol_wrapper = self
        self._call_protocol(self._twisted_protocol.makeConnection, self._transport)

    def logPrefix(self) -> str:
        """Return the log prefix of the wrapped Twisted protocol."""
        return _getLogPrefix(self._twisted_protocol)

    def _call_protocol(self, func: Callable[..., object], *args: object) -> None:
        """Call a protocol callback, disconnecting if it raises.

        Mirrors how the selectable-based reactors run protocol callbacks:
        inside the protocol's logging context, with any exception logged and
        turned into a ``connectionLost`` notification (see
        ``twisted.internet.selectreactor._drdw``).
        """
        try:
            log.callWithContext(  # type: ignore[no-untyped-call]
                {"system": self.logPrefix()}, func, *args
            )
        except BaseException:  # noqa: BLE001
            log.err()  # type: ignore[no-untyped-call]
            self._connection_lost(Failure(), close_transport=True)  # type: ignore[no-untyped-call]

    def _connection_lost(self, reason: Failure, close_transport: bool = False) -> None:
        """Notify the protocol that the connection was lost, exactly once."""
        if self._lost:
            return
        self._lost = True
        transport = self._transport
        if transport is not None:
            transport.stopProducing()
            transport.disconnecting = True
            if close_transport and not transport._aborting:
                # The protocol callback raised, so the connection is no longer
                # usable: drop any buffered data and close immediately rather
                # than waiting for a graceful flush.
                transport._transport.abort()  # type: ignore[attr-defined]
        self._twisted_protocol.connectionLost(reason)

    def data_received(self, data: bytes) -> None:
        self._call_protocol(self._twisted_protocol.dataReceived, data)

    def connection_lost(self, exc: Exception | None) -> None:
        if self._lost:
            return
        transport = self._transport
        if transport is not None and transport._aborting:
            self._connection_lost(Failure(error.ConnectionAborted()))  # type: ignore[no-untyped-call]
        elif exc is None:
            self._connection_lost(Failure(error.ConnectionDone()))  # type: ignore[no-untyped-call]
        elif isinstance(exc, OSError):
            # asyncio reports e.g. ECONNRESET here; Twisted reports the
            # corresponding OSError as a generic ConnectionLost.
            self._connection_lost(Failure(error.ConnectionLost()))  # type: ignore[no-untyped-call]
        else:
            self._connection_lost(Failure(exc))  # type: ignore[no-untyped-call]

    def pause_writing(self) -> None:
        """asyncio-initiated write flow control.

        When the write buffer exceeds the high water mark, asyncio calls this;
        we forward to the registered producer's ``pauseProducing`` so it stops
        generating data to write.
        """
        if self._transport is not None:
            self._call_protocol(self._transport.pauseProducer)

    def resume_writing(self) -> None:
        """asyncio-initiated write flow control.

        When the write buffer drains below the low water mark, asyncio calls
        this; we forward to the registered producer's ``resumeProducing``.

        The call is deferred: asyncio also inspects its own state right after
        invoking this callback, and a producer that aborts the connection here
        (as Twisted's abort tests do) would otherwise make asyncio schedule its
        connection-lost callback twice.
        """
        if self._transport is not None:
            loop = self._transport._loop or asyncio.get_event_loop()
            loop.call_soon(self._deferred_resume_writing)

    def _deferred_resume_writing(self) -> None:
        if self._transport is not None:
            self._call_protocol(self._transport.resumeProducer)


class AsyncioDatagramProtocol(asyncio.DatagramProtocol):
    """Bridges asyncio's datagram protocol into Twisted's DatagramProtocol world."""

    def __init__(self, twisted_protocol: DatagramProtocol) -> None:
        self._twisted_protocol = twisted_protocol
        # The listening port (if any) supplying the logging context; datagram
        # transports log with a " (UDP)" suffix, see udp.Port.setLogStr.
        self._logContext: ILoggingContext | object | None = None

    def setLogContext(self, context: ILoggingContext | object) -> None:
        """Set the object whose C{logPrefix} is used when logging."""
        self._logContext = context

    def connection_made(self, transport: asyncio.BaseTransport) -> None:
        # Twisted's DatagramProtocol.makeConnection is called by UDPListeningPort.startListening
        pass

    def datagram_received(self, data: bytes, addr: tuple[str, int]) -> None:
        logger = (
            self._logContext if self._logContext is not None else self._twisted_protocol
        )
        log.callWithContext(  # type: ignore[no-untyped-call]
            {"system": _getLogPrefix(logger)},
            self._twisted_protocol.datagramReceived,
            data,
            addr,
        )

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
