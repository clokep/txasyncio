import asyncio
import signal
from collections.abc import Iterable

from twisted.internet import error
from twisted.internet.interfaces import (
    IAddress,
    IProcessProtocol,
    IProcessTransport,
    IProducer,
    IReactorCore,
)
from twisted.python.failure import Failure
from zope.interface import implementer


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
