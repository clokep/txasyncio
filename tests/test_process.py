"""Tests for IReactorProcess."""

import asyncio
import tempfile
from unittest.mock import MagicMock

import pytest
from twisted.internet import error
from twisted.internet.interfaces import (
    IProcessProtocol,
    IProcessTransport,
    IReactorProcess,
)
from twisted.python.failure import Failure
from zope.interface import implementer

from txasyncio.asyncioreactor import AsyncioReactor


class TestInterfaceCompliance:
    def test_provides_ireactorprocess(self, reactor: AsyncioReactor) -> None:
        assert IReactorProcess.providedBy(reactor)


class TestReactorProcess:
    def test_spawnProcess_usePTY_raises(self, reactor: AsyncioReactor) -> None:
        with pytest.raises(NotImplementedError, match="usePTY is not supported"):
            reactor.spawnProcess(
                MagicMock(),
                "/bin/echo",
                usePTY=True,
            )

    def test_spawnProcess_uid_raises(self, reactor: AsyncioReactor) -> None:
        with pytest.raises(NotImplementedError, match="uid is not supported"):
            reactor.spawnProcess(
                MagicMock(),
                "/bin/echo",
                uid=1000,
            )

    def test_spawnProcess_gid_raises(self, reactor: AsyncioReactor) -> None:
        with pytest.raises(NotImplementedError, match="gid is not supported"):
            reactor.spawnProcess(
                MagicMock(),
                "/bin/echo",
                gid=1000,
            )

    def test_spawnProcess_executes(self, reactor: AsyncioReactor) -> None:
        received: list[tuple[str, bytes]] = []
        exited: list[object] = []
        ended: list[object] = []

        @implementer(IProcessProtocol)
        class TestProtocol:
            def childDataReceived(self, childFD: int, data: bytes) -> None:
                received.append(("data", data))

            def processExited(self, reason: object) -> None:
                exited.append(reason)
                reactor.crash()

            def processEnded(self, reason: object) -> None:
                ended.append(reason)

            def makeConnection(self, transport: object) -> None:
                pass

            def connectionMade(self) -> None:
                pass

            def outReceived(self, data: bytes) -> None:
                pass

            def errReceived(self, data: bytes) -> None:
                pass

            def inConnectionLost(self) -> None:
                pass

            def outConnectionLost(self) -> None:
                pass

            def errConnectionLost(self) -> None:
                pass

            def childConnectionLost(self, childFD: int) -> None:
                pass

            def dataReceived(self, data: bytes) -> None:
                pass

            def connectionLost(self, reason: object) -> None:
                pass

        proto = TestProtocol()
        transport = reactor.spawnProcess(
            proto,
            "/bin/echo",
            args=["hello"],
        )
        assert IProcessTransport.providedBy(transport)
        assert transport.pid is not None
        assert transport.pid > 0

        reactor.run(installSignalHandlers=False)

        assert len(exited) == 1
        assert len(ended) == 1

    def test_spawnProcess_stdin_stdout(self, reactor: AsyncioReactor) -> None:
        received: list[bytes] = []
        exited: list[object] = []
        ended: list[object] = []

        @implementer(IProcessProtocol)
        class TestProtocol:
            def childDataReceived(self, childFD: int, data: bytes) -> None:
                if childFD == 1:
                    received.append(data)

            def processExited(self, reason: object) -> None:
                exited.append(reason)
                reactor.crash()

            def processEnded(self, reason: object) -> None:
                ended.append(reason)

            def makeConnection(self, transport: object) -> None:
                pass

            def connectionMade(self) -> None:
                pass

            def outReceived(self, data: bytes) -> None:
                pass

            def errReceived(self, data: bytes) -> None:
                pass

            def inConnectionLost(self) -> None:
                pass

            def outConnectionLost(self) -> None:
                pass

            def errConnectionLost(self) -> None:
                pass

            def childConnectionLost(self, childFD: int) -> None:
                pass

            def dataReceived(self, data: bytes) -> None:
                pass

            def connectionLost(self, reason: object) -> None:
                pass

        proto = TestProtocol()
        transport = reactor.spawnProcess(
            proto,
            "/bin/cat",
        )
        assert IProcessTransport.providedBy(transport)

        def send_and_close() -> None:
            transport.writeToChild(0, b"hello-process\n")
            transport.closeChildFD(0)

        reactor.callWhenRunning(send_and_close)
        reactor.run(installSignalHandlers=False)

        assert len(received) >= 1
        assert b"hello-process" in b"".join(received)
        assert len(exited) == 1
        assert len(ended) == 1

    def test_spawnProcess_stderr(self, reactor: AsyncioReactor) -> None:
        received: list[bytes] = []
        exited: list[object] = []
        ended: list[object] = []

        @implementer(IProcessProtocol)
        class TestProtocol:
            def childDataReceived(self, childFD: int, data: bytes) -> None:
                if childFD == 2:
                    received.append(data)

            def processExited(self, reason: object) -> None:
                exited.append(reason)
                reactor.crash()

            def processEnded(self, reason: object) -> None:
                ended.append(reason)

            def makeConnection(self, transport: object) -> None:
                pass

            def connectionMade(self) -> None:
                pass

            def outReceived(self, data: bytes) -> None:
                pass

            def errReceived(self, data: bytes) -> None:
                pass

            def inConnectionLost(self) -> None:
                pass

            def outConnectionLost(self) -> None:
                pass

            def errConnectionLost(self) -> None:
                pass

            def childConnectionLost(self, childFD: int) -> None:
                pass

            def dataReceived(self, data: bytes) -> None:
                pass

            def connectionLost(self, reason: object) -> None:
                pass

        proto = TestProtocol()
        transport = reactor.spawnProcess(
            proto,
            "/bin/sh",
            args=["-c", "echo 'error-msg' >&2"],
        )
        assert IProcessTransport.providedBy(transport)

        reactor.run(installSignalHandlers=False)

        assert len(received) >= 1
        assert b"error-msg" in b"".join(received)
        assert len(exited) == 1
        assert len(ended) == 1

    def test_spawnProcess_custom_env(self, reactor: AsyncioReactor) -> None:
        received: list[bytes] = []
        exited: list[object] = []

        @implementer(IProcessProtocol)
        class TestProtocol:
            def childDataReceived(self, childFD: int, data: bytes) -> None:
                if childFD == 1:
                    received.append(data)

            def processExited(self, reason: object) -> None:
                exited.append(reason)
                reactor.crash()

            def processEnded(self, reason: object) -> None:
                pass

            def makeConnection(self, transport: object) -> None:
                pass

            def connectionMade(self) -> None:
                pass

            def outReceived(self, data: bytes) -> None:
                pass

            def errReceived(self, data: bytes) -> None:
                pass

            def inConnectionLost(self) -> None:
                pass

            def outConnectionLost(self) -> None:
                pass

            def errConnectionLost(self) -> None:
                pass

            def childConnectionLost(self, childFD: int) -> None:
                pass

            def dataReceived(self, data: bytes) -> None:
                pass

            def connectionLost(self, reason: object) -> None:
                pass

        proto = TestProtocol()
        reactor.spawnProcess(
            proto,
            "/usr/bin/env",
            env={"TEST_VAR": "test_value"},
        )

        reactor.run(installSignalHandlers=False)

        assert any(b"TEST_VAR=test_value" in data for data in received)

    def test_spawnProcess_with_path(self, reactor: AsyncioReactor) -> None:
        received: list[bytes] = []
        exited: list[object] = []

        @implementer(IProcessProtocol)
        class TestProtocol:
            def childDataReceived(self, childFD: int, data: bytes) -> None:
                if childFD == 1:
                    received.append(data)

            def processExited(self, reason: object) -> None:
                exited.append(reason)
                reactor.crash()

            def processEnded(self, reason: object) -> None:
                pass

            def makeConnection(self, transport: object) -> None:
                pass

            def connectionMade(self) -> None:
                pass

            def outReceived(self, data: bytes) -> None:
                pass

            def errReceived(self, data: bytes) -> None:
                pass

            def inConnectionLost(self) -> None:
                pass

            def outConnectionLost(self) -> None:
                pass

            def errConnectionLost(self) -> None:
                pass

            def childConnectionLost(self, childFD: int) -> None:
                pass

            def dataReceived(self, data: bytes) -> None:
                pass

            def connectionLost(self, reason: object) -> None:
                pass

        proto = TestProtocol()
        with tempfile.TemporaryDirectory() as tmpdir:
            reactor.spawnProcess(
                proto,
                "/bin/pwd",
                path=tmpdir,
            )

            reactor.run(installSignalHandlers=False)

        assert len(received) >= 1
        assert b"/tmp/" in b"".join(received) or b"/private/var/" in b"".join(received)

    def test_spawnProcess_nonzero_exit(self, reactor: AsyncioReactor) -> None:
        exited: list[object] = []
        ended: list[object] = []

        @implementer(IProcessProtocol)
        class TestProtocol:
            def childDataReceived(self, childFD: int, data: bytes) -> None:
                pass

            def processExited(self, reason: object) -> None:
                exited.append(reason)
                reactor.crash()

            def processEnded(self, reason: object) -> None:
                ended.append(reason)

            def makeConnection(self, transport: object) -> None:
                pass

            def connectionMade(self) -> None:
                pass

            def outReceived(self, data: bytes) -> None:
                pass

            def errReceived(self, data: bytes) -> None:
                pass

            def inConnectionLost(self) -> None:
                pass

            def outConnectionLost(self) -> None:
                pass

            def errConnectionLost(self) -> None:
                pass

            def childConnectionLost(self, childFD: int) -> None:
                pass

            def dataReceived(self, data: bytes) -> None:
                pass

            def connectionLost(self, reason: object) -> None:
                pass

        proto = TestProtocol()
        reactor.spawnProcess(
            proto,
            "/bin/sh",
            args=["-c", "exit 42"],
        )

        reactor.run(installSignalHandlers=False)

        assert len(exited) == 1
        reason = exited[0]
        assert isinstance(reason, Failure)
        assert reason.check(error.ProcessTerminated) is not None  # type: ignore[no-untyped-call]
        assert reason.value.exitCode == 42  # type: ignore[union-attr]

    def test_transport_writeToChild(self, reactor: AsyncioReactor) -> None:
        transport = reactor.spawnProcess(
            MagicMock(),
            "/bin/cat",
        )
        transport.writeToChild(0, b"test-data\n")
        transport.closeChildFD(0)

    def test_transport_signalProcess(self, reactor: AsyncioReactor) -> None:
        exited: list[object] = []

        @implementer(IProcessProtocol)
        class TestProtocol:
            def childDataReceived(self, childFD: int, data: bytes) -> None:
                pass

            def processExited(self, reason: object) -> None:
                exited.append(reason)
                reactor.crash()

            def processEnded(self, reason: object) -> None:
                pass

            def makeConnection(self, transport: object) -> None:
                pass

            def connectionMade(self) -> None:
                pass

            def outReceived(self, data: bytes) -> None:
                pass

            def errReceived(self, data: bytes) -> None:
                pass

            def inConnectionLost(self) -> None:
                pass

            def outConnectionLost(self) -> None:
                pass

            def errConnectionLost(self) -> None:
                pass

            def childConnectionLost(self, childFD: int) -> None:
                pass

            def dataReceived(self, data: bytes) -> None:
                pass

            def connectionLost(self, reason: object) -> None:
                pass

        proto = TestProtocol()
        transport = reactor.spawnProcess(
            proto,
            "/bin/sleep",
            args=["10"],
        )
        transport.signalProcess("TERM")

        reactor.run(installSignalHandlers=False)

        assert len(exited) == 1
        reason = exited[0]
        assert isinstance(reason, Failure)
        assert reason.check(error.ProcessTerminated) is not None  # type: ignore[no-untyped-call]

    def test_transport_loseConnection(self, reactor: AsyncioReactor) -> None:
        transport = reactor.spawnProcess(
            MagicMock(),
            "/bin/cat",
        )
        transport.loseConnection()
        assert transport.disconnecting is True  # type: ignore[attr-defined]

    def test_spawnProcess_without_run_creates_no_pending_tasks(
        self, reactor: AsyncioReactor, loop: asyncio.AbstractEventLoop
    ) -> None:
        # The tasks that pump the child's output and wait for it to exit
        # must only be created once the reactor runs.  Creating them eagerly
        # leaves coroutines that are never awaited ("coroutine
        # 'AsyncioProcessTransport._reader/_waiter' was never awaited") when
        # a process is spawned but the reactor is never run.
        reactor.spawnProcess(
            MagicMock(),
            "/bin/cat",
        )
        assert asyncio.all_tasks(loop) == set()

    def test_transport_getPeer_raises(self, reactor: AsyncioReactor) -> None:
        transport = reactor.spawnProcess(
            MagicMock(),
            "/bin/echo",
            args=["test"],
        )
        with pytest.raises(NotImplementedError):
            transport.getPeer()

    def test_transport_getHost_raises(self, reactor: AsyncioReactor) -> None:
        transport = reactor.spawnProcess(
            MagicMock(),
            "/bin/echo",
            args=["test"],
        )
        with pytest.raises(NotImplementedError):
            transport.getHost()

    def test_transport_write_and_writeSequence(self, reactor: AsyncioReactor) -> None:
        transport = reactor.spawnProcess(
            MagicMock(),
            "/bin/cat",
        )
        transport.write(b"hello\n")
        transport.writeSequence([b"world\n"])

    def test_transport_closeStdin(self, reactor: AsyncioReactor) -> None:
        transport = reactor.spawnProcess(
            MagicMock(),
            "/bin/cat",
        )
        transport.closeStdin()

    def test_transport_closeStdout(self, reactor: AsyncioReactor) -> None:
        transport = reactor.spawnProcess(
            MagicMock(),
            "/bin/echo",
            args=["test"],
        )
        transport.closeStdout()

    def test_transport_closeStderr(self, reactor: AsyncioReactor) -> None:
        transport = reactor.spawnProcess(
            MagicMock(),
            "/bin/echo",
            args=["test"],
        )
        transport.closeStderr()

    def test_transport_signal_invalid_name(self, reactor: AsyncioReactor) -> None:
        transport = reactor.spawnProcess(
            MagicMock(),
            "/bin/echo",
            args=["test"],
        )
        with pytest.raises(ValueError, match="Unknown signal"):
            transport.signalProcess("NOTASIGNAL")

    def test_process_exited_already(self, reactor: AsyncioReactor) -> None:
        exited: list[object] = []

        @implementer(IProcessProtocol)
        class TestProtocol:
            def childDataReceived(self, childFD: int, data: bytes) -> None:
                pass

            def processExited(self, reason: object) -> None:
                exited.append(reason)
                reactor.crash()

            def processEnded(self, reason: object) -> None:
                pass

            def makeConnection(self, transport: object) -> None:
                pass

            def connectionMade(self) -> None:
                pass

            def outReceived(self, data: bytes) -> None:
                pass

            def errReceived(self, data: bytes) -> None:
                pass

            def inConnectionLost(self) -> None:
                pass

            def outConnectionLost(self) -> None:
                pass

            def errConnectionLost(self) -> None:
                pass

            def childConnectionLost(self, childFD: int) -> None:
                pass

            def dataReceived(self, data: bytes) -> None:
                pass

            def connectionLost(self, reason: object) -> None:
                pass

        proto = TestProtocol()
        transport = reactor.spawnProcess(
            proto,
            "/bin/echo",
            args=["done"],
        )

        reactor.run(installSignalHandlers=False)

        with pytest.raises(error.ProcessExitedAlready):
            transport.signalProcess("TERM")
