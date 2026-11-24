import asyncio
import signal
import socket
import struct
from collections.abc import Iterable
from typing import TYPE_CHECKING, cast

from twisted.internet import error
from twisted.internet.address import IPv4Address, IPv6Address
from twisted.internet.interfaces import (
    IAddress,
    IConsumer,
    IProcessProtocol,
    IProcessTransport,
    IProducer,
    IProtocol,
    IPushProducer,
    IReactorCore,
    ISSLTransport,
    ITransport,
)
from twisted.python.failure import Failure
from zope.interface import implementer

from txasyncio._helpers import _address_from_sockaddr, _dataMustBeBytes, _getLogPrefix

if TYPE_CHECKING:
    from txasyncio._protocols import AsyncioProtocol


@implementer(IProcessTransport)
class AsyncioProcessTransport:
    """Wraps an L{asyncio.subprocess.Process} as an L{IProcessTransport}.

    Bridges asyncio's stream-based process I/O into Twisted's
    event-driven L{IProcessProtocol} callbacks.
    """

    pid: int | None = None
    disconnecting = False

    def __init__(
        self,
        reactor: IReactorCore,
        loop: asyncio.AbstractEventLoop,
        proto: IProcessProtocol,
        process: asyncio.subprocess.Process,
        childFDs: dict[int, int | str],
    ) -> None:
        self._reactor = reactor
        self._loop = loop
        self._protocol = proto
        self._process = process
        self._childFDs = childFDs
        self._finished = False  # process has exited
        self._open_write_fds: set[int] = set()
        self._open_read_fds: set[int] = set()
        self._exit_reason: Failure | None = None
        self._ended = False

        self.pid = self._process.pid

        for child_fd, target in childFDs.items():
            if target == "w":
                self._open_write_fds.add(child_fd)
            elif target == "r":
                self._open_read_fds.add(child_fd)

        self._protocol.makeConnection(self)

        # Only start streaming the child's output and waiting for it to
        # exit once the reactor is running.  Creating these tasks eagerly
        # leaves abandoned coroutines ("coroutine
        # 'AsyncioProcessTransport._reader/_waiter' was never awaited")
        # when a process is spawned but the reactor is never run.
        self._reactor.callWhenRunning(self._start_process_io)

    # ------------------------------------------------------------------
    # Asyncio bridge internals
    # ------------------------------------------------------------------

    def _start_process_io(self) -> None:
        if self._process.stdout:
            self._loop.create_task(self._reader(1, self._process.stdout))
        if self._process.stderr:
            self._loop.create_task(self._reader(2, self._process.stderr))
        self._loop.create_task(self._waiter())

    async def _reader(self, childFD: int, stream: asyncio.StreamReader) -> None:
        try:
            while not stream.at_eof():
                data = await stream.read(65536)
                if not data:
                    break
                self._protocol.childDataReceived(childFD, data)
        except (ConnectionResetError, BrokenPipeError, ValueError):
            pass
        finally:
            self._protocol.childConnectionLost(childFD)
            self._open_read_fds.discard(childFD)
            self._maybe_ended()

    async def _waiter(self) -> None:
        try:
            exit_code = await self._process.wait()
        except Exception:  # noqa: BLE001
            return

        if exit_code == 0:
            reason = Failure(error.ProcessDone(exit_code))  # type: ignore[no-untyped-call]
        else:
            signo: int | None = None
            ec: int | None = exit_code
            if exit_code < 0:
                signo = -exit_code
                ec = None
            reason = Failure(
                error.ProcessTerminated(exitCode=ec, signal=signo, status=exit_code)  # type: ignore[no-untyped-call]
            )

        self._finished = True
        self._exit_reason = reason
        self._protocol.processExited(reason)
        self._maybe_ended()

    def _maybe_ended(self) -> None:
        if self._finished and not self._open_read_fds and not self._ended:
            self._ended = True
            assert self._exit_reason is not None
            self._protocol.processEnded(self._exit_reason)

    # ------------------------------------------------------------------
    # IProcessTransport
    # ------------------------------------------------------------------

    def writeToChild(self, childFD: int, data: bytes) -> None:
        if childFD == 0 and self._process.stdin is not None:
            self._process.stdin.write(data)
            return
        raise KeyError(childFD)

    def closeChildFD(self, childFD: int) -> None:
        if childFD == 0 and self._process.stdin is not None:
            if not self._process.stdin.is_closing():
                self._process.stdin.close()
        elif childFD in self._open_read_fds:
            pass

    def closeStdin(self) -> None:
        if self._process.stdin is not None and not self._process.stdin.is_closing():
            self._process.stdin.close()

    def closeStdout(self) -> None:
        pass

    def closeStderr(self) -> None:
        pass

    def loseConnection(self) -> None:
        self.disconnecting = True
        self.closeStdin()

    def signalProcess(self, signalID: str | int) -> None:
        if self._finished:
            raise error.ProcessExitedAlready()

        if isinstance(signalID, str):
            sig_name = f"SIG{signalID}"
            sig = getattr(signal, sig_name, None)
            if sig is None:
                raise ValueError(f"Unknown signal name: {signalID!r}")
            self._process.send_signal(sig)
        else:
            self._process.send_signal(signalID)

    # ------------------------------------------------------------------
    # ITransport (for stdin compatibility)
    # ------------------------------------------------------------------

    def write(self, data: bytes) -> None:
        if self._process.stdin is not None and not self._process.stdin.is_closing():
            self._process.stdin.write(data)

    def writeSequence(self, data: Iterable[bytes]) -> None:
        for chunk in data:
            self.write(chunk)

    def getPeer(self) -> IAddress:
        raise NotImplementedError("Process transports have no peer address")

    def getHost(self) -> IAddress:
        raise NotImplementedError("Process transports have no host address")

    def registerProducer(self, producer: IProducer, streaming: bool) -> None:
        pass

    def unregisterProducer(self) -> None:
        pass


@implementer(ITransport, IConsumer, IPushProducer)
class AsyncioTransport:
    """Wraps an asyncio transport as a Twisted transport.

    Implements `IConsumer` and `IPushProducer` because Twisted protocols call
    these methods directly on the transport object:

    - `twisted.web._newclient.TransportProxyProducer` calls `pauseProducing()`
      after receiving all HTTP headers to apply TCP backpressure while the
      application processes the response body.
    - `twisted.web.http.HTTPChannel` calls `registerProducer()` for streaming
      write flow control.
    """

    def __init__(
        self,
        transport: asyncio.BaseTransport,
        loop: asyncio.AbstractEventLoop | None = None,
        twisted_protocol: IProtocol | None = None,
    ) -> None:
        self._transport = transport
        self._producer: IProducer | None = None
        self._streamingProducer = False
        self._loop = loop
        self._twisted_protocol = twisted_protocol
        # Set by AsyncioProtocol so producer callbacks scheduled from
        # asyncio-context code can be routed through its error handling.
        self._protocol_wrapper: AsyncioProtocol | None = None

    def logPrefix(self) -> str:
        """Return the log prefix of the protocol this transport serves."""
        if self._twisted_protocol is None:
            return "-"
        return _getLogPrefix(self._twisted_protocol)

    def write(self, data: bytes) -> None:
        _dataMustBeBytes(data)
        self._transport.write(data)  # type: ignore[attr-defined]
        # Non-streaming (pull) producers (e.g., twisted.protocols.basic.FileSender)
        # expect resumeProducing() to be called after each write to request the
        # next chunk.  Schedule the call asynchronously to avoid reentrancy /
        # stack overflow when the producer calls write() from resumeProducing().
        if self._producer is not None and not self._streamingProducer:
            (self._loop or asyncio.get_event_loop()).call_soon(
                self._resume_pull_producer
            )

    def _resume_pull_producer(self) -> None:
        """Ask a non-streaming producer for its next chunk of data."""
        wrapper = self._protocol_wrapper
        if wrapper is not None:
            wrapper._call_protocol(self.resumeProducer)
        else:
            self.resumeProducer()

    def writeSequence(self, data: Iterable[bytes]) -> None:
        chunks = list(data)
        # Like twisted.internet.abstract.FileDescriptor.writeSequence, validate
        # every element before writing anything so a bad element cannot result
        # in a partial write.
        for chunk in chunks:
            _dataMustBeBytes(chunk)
        for chunk in chunks:
            self._transport.write(chunk)  # type: ignore[attr-defined]

    def loseConnection(self) -> None:
        if self._aborting:
            return
        self.disconnecting = True
        self._transport.close()

    def startReading(self) -> None:
        """Allow the transport to receive data (see L{ITCPTransport})."""
        if isinstance(self._transport, asyncio.ReadTransport):
            self._transport.resume_reading()

    def stopReading(self) -> None:
        """Stop the transport from receiving data (see L{ITCPTransport})."""
        if isinstance(self._transport, asyncio.ReadTransport):
            self._transport.pause_reading()

    def getPeer(self) -> IPv4Address | IPv6Address:
        return _address_from_sockaddr(self._transport.get_extra_info("peername"), "TCP")

    def getHost(self) -> IPv4Address | IPv6Address:
        return _address_from_sockaddr(self._transport.get_extra_info("sockname"), "TCP")

    # IConsumer
    def registerProducer(self, producer: IProducer, streaming: bool) -> None:
        """Register a producer for write flow control.

        Called by Twisted protocols (e.g., ``HTTPChannel.connectionMade``) to
        register for streaming write backpressure.  When the asyncio write
        buffer fills, ``ProtocolWrapper.pause_writing`` delegates to the
        registered producer's ``pauseProducing``.
        """
        if self._producer is not None:
            raise RuntimeError("Cannot register producer")
        self._producer = producer
        self._streamingProducer = streaming
        if not streaming:
            producer.resumeProducing()  # type: ignore[attr-defined]

    def unregisterProducer(self) -> None:
        """Unregister the current producer."""
        self._producer = None

    # IPushProducer
    def pauseProducing(self) -> None:
        """Pause asyncio reading to apply TCP backpressure.

        Called by ``TransportProxyProducer`` in Twisted's HTTP client
        (``_newclient.py``) after all headers are received, preventing body
        bytes from arriving before the application is ready.
        """
        if isinstance(self._transport, asyncio.ReadTransport):
            self._transport.pause_reading()

    def resumeProducing(self) -> None:
        """Resume asyncio reading.

        Called when the application is ready to receive more data.
        """
        if isinstance(self._transport, asyncio.ReadTransport):
            self._transport.resume_reading()

    def stopProducing(self) -> None:
        """Stop the registered producer and clear it.

        Called by ``ProtocolWrapper.connection_lost`` when the connection closes.
        """
        if self._producer is not None:
            self._producer.stopProducing()
        self._producer = None

    # Not part of any Twisted interface — internal to this library.
    # Called by ProtocolWrapper to delegate asyncio write-flow-control
    # (pause_writing / resume_writing) to the registered producer.

    def pauseProducer(self) -> None:
        if self._producer is not None:
            self._producer.pauseProducing()  # type: ignore[attr-defined]

    def resumeProducer(self) -> None:
        if self._producer is not None:
            self._producer.resumeProducing()  # type: ignore[attr-defined]

    # ITCPTransport
    def abortConnection(self) -> None:
        if self.disconnecting or self._aborting:
            return
        self._aborting = True
        self.stopProducing()
        self.disconnecting = True
        # Force a TCP reset instead of an orderly FIN, like
        # twisted.internet.tcp._SocketCloser._closeSocket does for aborts, so
        # the peer observes ConnectionLost rather than ConnectionDone.
        sock = self._transport.get_extra_info("socket")
        if sock is not None:
            try:
                sock.setsockopt(
                    socket.SOL_SOCKET, socket.SO_LINGER, struct.pack("ii", 1, 0)
                )
            except OSError:
                pass
        # Unlike close(), abort() drops any buffered data, matching the
        # semantics of twisted.internet.tcp._AbortingMixin.abortConnection.
        cast(asyncio.WriteTransport, self._transport).abort()

    def loseWriteConnection(self) -> None:
        self._transport.close()

    def getTcpNoDelay(self) -> bool:
        sock = self._transport.get_extra_info("socket")
        if sock is not None:
            return bool(sock.getsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY))
        return False

    def setTcpNoDelay(self, enabled: bool) -> None:
        sock = self._transport.get_extra_info("socket")
        if sock is not None:
            sock.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, enabled)

    def getTcpKeepAlive(self) -> bool:
        sock = self._transport.get_extra_info("socket")
        if sock is not None:
            return bool(sock.getsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE))
        return False

    def setTcpKeepAlive(self, enabled: bool) -> None:
        sock = self._transport.get_extra_info("socket")
        if sock is not None:
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_KEEPALIVE, enabled)

    # This isn't on the interface
    disconnecting = False
    # Set by abortConnection(); used to report ConnectionAborted as the
    # connectionLost() reason, like twisted.internet.tcp._AbortingMixin.
    _aborting = False


@implementer(ISSLTransport)
class AsyncioSSLTransport(AsyncioTransport):
    """An AsyncioTransport that wraps an SSL/TLS connection.

    Provides ``ISSLTransport`` so that Twisted code (e.g. ``HTTPChannel.isSecure``)
    can detect that the connection is encrypted.
    """

    def getPeerCertificate(self) -> object:
        return self._transport.get_extra_info("peercert")
