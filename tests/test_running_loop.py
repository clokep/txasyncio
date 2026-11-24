"""Regression tests for calling the synchronous reactor API from inside the
running event loop.

``AsyncioReactor`` implements its synchronous API (``listenTCP``, ``listenSSL``,
``connectTCP``, ...) by awaiting asyncio setup coroutines through
``run_coroutine_sync``.  When such a call is made from a callback running on the
loop's own thread -- which Twisted's generic reactor test harness does, e.g. in
``assertPeerClosedOnEMFILE`` -- the reactor must not block waiting for the loop
to make progress, because that deadlocks the very loop that would have to run
the setup coroutine.
"""

import asyncio

from twisted.internet.interfaces import IListeningPort
from twisted.internet.protocol import ServerFactory

from txasyncio.asyncioreactor import AsyncioReactor, run_coroutine_sync


class TestRunCoroutineSyncFromLoopThread:
    """``run_coroutine_sync`` called from a callback on the loop's own thread."""

    def test_returns_result(self, reactor: AsyncioReactor) -> None:
        async def work() -> int:
            await asyncio.sleep(0)
            return 42

        results: list[int] = []
        errors: list[BaseException] = []

        def in_loop() -> None:
            try:
                results.append(
                    run_coroutine_sync(work(), timeout=5, loop=reactor._loop)
                )
            except BaseException as exc:  # noqa: BLE001 - recorded for the assert
                errors.append(exc)
            finally:
                reactor.stop()

        reactor.callLater(0, in_loop)
        reactor.run(installSignalHandlers=False)

        assert errors == []
        assert results == [42]

    def test_propagates_exception(self, reactor: AsyncioReactor) -> None:
        async def boom() -> None:
            raise ValueError("boom")

        errors: list[BaseException] = []

        def in_loop() -> None:
            try:
                run_coroutine_sync(boom(), timeout=5, loop=reactor._loop)
            except BaseException as exc:  # noqa: BLE001 - recorded for the assert
                errors.append(exc)
            finally:
                reactor.stop()

        reactor.callLater(0, in_loop)
        reactor.run(installSignalHandlers=False)

        assert len(errors) == 1
        assert isinstance(errors[0], ValueError)
        assert str(errors[0]) == "boom"


class TestSynchronousAPIWithinRunningLoop:
    """The synchronous reactor API must work from inside the running loop."""

    def test_listenTCP(self, reactor: AsyncioReactor) -> None:
        ports: list[object] = []
        errors: list[BaseException] = []

        def start() -> None:
            try:
                port = reactor.listenTCP(0, ServerFactory())
                ports.append(port)
                port.stopListening()
            except BaseException as exc:  # noqa: BLE001 - recorded for the assert
                errors.append(exc)
            # Stop on a later tick so the port's close can complete first.
            reactor.callLater(0, reactor.stop)

        reactor.callLater(0, start)
        reactor.run(installSignalHandlers=False)

        assert errors == []
        assert len(ports) == 1
        assert IListeningPort.providedBy(ports[0])
