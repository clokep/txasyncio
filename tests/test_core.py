"""Tests for IReactorCore, IReactorFDSet, IReactorThreads, and signal handling."""

import asyncio
import os
import signal
import threading
from typing import Any

import pytest
from twisted.internet import defer, error
from twisted.internet.interfaces import (
    IReactorCore,
    IReactorFDSet,
    IReactorThreads,
    IReadDescriptor,
    IWriteDescriptor,
)
from zope.interface import implementer

from txasyncio.asyncioreactor import AsyncioReactor


@implementer(IReadDescriptor, IWriteDescriptor)
class _TestFD:
    """Test double implementing both IReadDescriptor and IWriteDescriptor."""

    def __init__(self, fd: int = 0) -> None:
        self._fd = fd

    def doRead(self) -> None:
        return None

    def doWrite(self) -> None:
        return None

    def fileno(self) -> int:
        return self._fd

    def connectionLost(self, reason: object) -> None:
        pass

    def logPrefix(self) -> str:
        return "TestFD"


class TestInterfaceCompliance:
    def test_provides_icore(self, reactor: AsyncioReactor) -> None:
        assert IReactorCore.providedBy(reactor)

    def test_provides_ifdset(self, reactor: AsyncioReactor) -> None:
        assert IReactorFDSet.providedBy(reactor)

    def test_provides_ithreads(self, reactor: AsyncioReactor) -> None:
        assert IReactorThreads.providedBy(reactor)


class TestReactorFDSet:
    """Tests for IReactorFDSet stubs.

    AsyncioReactor does not support low-level FD monitoring — these
    methods raise NotImplementedError.  removeAll is a no-op stub
    required by trial.
    """

    def test_addReader_raises(self, reactor: AsyncioReactor) -> None:
        with pytest.raises(NotImplementedError):
            reactor.addReader(_TestFD(42))

    def test_addWriter_raises(self, reactor: AsyncioReactor) -> None:
        with pytest.raises(NotImplementedError):
            reactor.addWriter(_TestFD(42))

    def test_removeReader_raises(self, reactor: AsyncioReactor) -> None:
        with pytest.raises(NotImplementedError):
            reactor.removeReader(_TestFD(42))

    def test_removeWriter_raises(self, reactor: AsyncioReactor) -> None:
        with pytest.raises(NotImplementedError):
            reactor.removeWriter(_TestFD(42))

    def test_getReaders_raises(self, reactor: AsyncioReactor) -> None:
        with pytest.raises(NotImplementedError):
            reactor.getReaders()

    def test_getWriters_raises(self, reactor: AsyncioReactor) -> None:
        with pytest.raises(NotImplementedError):
            reactor.getWriters()

    def test_removeAll_empty(self, reactor: AsyncioReactor) -> None:
        assert reactor.removeAll() == []


class TestReactorCore:
    def test_initial_state(self, reactor: AsyncioReactor) -> None:
        assert reactor.running is False
        assert reactor._started is False
        assert reactor._stopped is True

    def test_run_and_crash(self, reactor: AsyncioReactor) -> None:
        reactor.callWhenRunning(reactor.crash)
        reactor.run(installSignalHandlers=False)
        assert reactor.running is False

    def test_stop(self, reactor: AsyncioReactor) -> None:
        def stop_it() -> None:
            reactor.stop()

        reactor.callWhenRunning(stop_it)
        reactor.run(installSignalHandlers=False)
        assert reactor.running is False

    def test_stop_when_not_running(self, reactor: AsyncioReactor) -> None:
        # Matches Twisted's ReactorBase: stopping a reactor that was never
        # started raises (and ReactorNotRunning is a RuntimeError subclass).
        with pytest.raises(error.ReactorNotRunning):
            reactor.stop()

    def test_callWhenRunning(self, reactor: AsyncioReactor) -> None:
        called = []

        def callback() -> None:
            called.append(True)
            reactor.crash()

        reactor.callWhenRunning(callback)
        reactor.run(installSignalHandlers=False)
        assert called == [True]

    def test_fireSystemEvent(self, reactor: AsyncioReactor) -> None:
        events: list[str] = []

        def on_startup() -> None:
            events.append("startup")
            reactor.crash()

        reactor.addSystemEventTrigger("after", "startup", on_startup)
        reactor.run(installSignalHandlers=False)
        assert "startup" in events

    def test_iterate(self, reactor: AsyncioReactor) -> None:
        called = []
        reactor.callLater(0, lambda: called.append(True))
        reactor.iterate(delay=0.01)
        assert called == [True]


class TestReactorThreads:
    def test_getThreadPool(self, reactor: AsyncioReactor) -> None:
        tp = reactor.getThreadPool()
        assert tp is not None
        assert tp is reactor.getThreadPool()

    def test_callFromThread(self, reactor: AsyncioReactor) -> None:
        results: list[str] = []

        def callback() -> None:
            results.append("called")
            reactor.crash()

        reactor.callWhenRunning(lambda: reactor.callFromThread(callback))
        reactor.run(installSignalHandlers=False)
        assert results == ["called"]

    def test_suggestThreadPoolSize(self, reactor: AsyncioReactor) -> None:
        reactor.suggestThreadPoolSize(5)
        tp = reactor.getThreadPool()
        assert tp is not None

    def test_threadpool_not_started_until_reactor_runs(
        self, reactor: AsyncioReactor
    ) -> None:
        # The threadpool must not spawn worker threads until the reactor
        # actually runs.  Starting it eagerly leaks non-daemon threads that
        # block interpreter shutdown (and thus `pytest`) once tests finish.
        tp = reactor.getThreadPool()
        assert tp.started is False
        assert tp.threads == []

    def test_threadpool_starts_when_reactor_runs(self, reactor: AsyncioReactor) -> None:
        results: list[bool] = []

        def check() -> None:
            results.append(reactor.getThreadPool().started)
            reactor.crash()

        reactor.callWhenRunning(check)
        reactor.run(installSignalHandlers=False)
        assert results == [True]


class TestSignalHandling:
    def test_signals_not_installed_by_default(self, reactor: AsyncioReactor) -> None:
        assert reactor._installSignalHandlers is False
        assert reactor._saved_signals == {}

    def test_signals_installed_when_requested(self, reactor: AsyncioReactor) -> None:
        reactor.callWhenRunning(reactor.crash)
        reactor.run(installSignalHandlers=True)
        assert reactor._saved_signals == {}


class TestDeferredBridge:
    def test_deferred_from_coroutine_fires(self, reactor: AsyncioReactor) -> None:
        results: list[str] = []

        async def work() -> str:
            return "done"

        def callback(result: str) -> None:
            results.append(result)
            reactor.crash()

        def start() -> None:
            d = defer.Deferred.fromCoroutine(work())
            d.addCallback(callback)

        reactor.callWhenRunning(start)
        reactor.run(installSignalHandlers=False)
        assert results == ["done"]

    def test_deferred_chained_callbacks(self, reactor: AsyncioReactor) -> None:
        order: list[int] = []

        def step1(x: int) -> int:
            order.append(x)
            return x + 1

        def step2(x: int) -> int:
            order.append(x)
            return x + 1

        def step3(x: int) -> int:
            order.append(x)
            return x

        def start() -> None:
            d = defer.succeed(1)
            d.addCallback(step1)
            d.addCallback(step2)
            d.addCallback(step3)

        def stop_reactor() -> None:
            reactor.crash()

        reactor.callWhenRunning(start)
        reactor.callWhenRunning(stop_reactor)
        reactor.run(installSignalHandlers=False)
        assert order == [1, 2, 3]

    def test_deferred_errback(self, reactor: AsyncioReactor) -> None:
        errors: list[str] = []

        async def fail() -> None:
            raise ValueError("test error")

        def handle_error(failure: Any) -> None:
            errors.append(failure.getErrorMessage())
            reactor.crash()

        def start() -> None:
            d = defer.Deferred.fromCoroutine(fail())
            d.addErrback(handle_error)

        reactor.callWhenRunning(start)
        reactor.run(installSignalHandlers=False)
        assert errors == ["test error"]

    def test_asyncio_task_via_fromFuture(self, reactor: AsyncioReactor) -> None:
        results: list[int] = []

        async def work() -> int:
            await asyncio.sleep(0)
            return 99

        def callback(result: int) -> None:
            results.append(result)
            reactor.crash()

        def start() -> None:
            future = asyncio.get_event_loop().create_task(work())
            d = defer.Deferred.fromFuture(future)
            d.addCallback(callback)

        reactor.callWhenRunning(start)
        reactor.run(installSignalHandlers=False)
        assert results == [99]

    def test_reactor_restart_after_crash(self, reactor: AsyncioReactor) -> None:
        run_count = 0

        def count_and_maybe_stop() -> None:
            nonlocal run_count
            run_count += 1
            if run_count == 1:
                reactor.crash()
            else:
                reactor.crash()

        reactor.callWhenRunning(count_and_maybe_stop)
        reactor.run(installSignalHandlers=False)
        assert run_count == 1

        reactor.callWhenRunning(count_and_maybe_stop)
        reactor.run(installSignalHandlers=False)
        assert run_count == 2


class TestReactorTimerLifecycle:
    """Tests for the asyncio-backed reactor's timer handling and lifecycle.

    Each test gets its own reactor and event loop.
    """

    # How long to wait for the reactor to stop before deciding it never will.
    STOP_TIMEOUT_SECONDS = 10.0

    def setup_method(self) -> None:
        self.loop = asyncio.new_event_loop()
        self.reactor = AsyncioReactor(self.loop)
        self._watchdog_fired: threading.Event | None = None

    def teardown_method(self) -> None:
        # crash stops the threadpool the resolver may have created, and is
        # safe to call on a loop that is not running.
        self.reactor.crash()
        self.loop.close()

    def _run_reactor_on_thread(self) -> threading.Thread:
        """Run `reactor.run()` on a worker thread.

        The caller is responsible for stopping the reactor. If `run()` fails to
        return, a watchdog force-stops it and the caller should assert on
        `_watchdog_fired`.
        """
        returned = threading.Event()
        watchdog_fired = threading.Event()
        self._watchdog_fired = watchdog_fired

        def run() -> None:
            try:
                self.reactor.run(installSignalHandlers=False)
            finally:
                returned.set()

        def watchdog() -> None:
            if not returned.wait(self.STOP_TIMEOUT_SECONDS):
                watchdog_fired.set()
                # `stop()` did not break out of `run_forever()`. Force it so the
                # test reports a failure rather than hanging.
                self.reactor.callFromThread(self.reactor.crash)

        thread = threading.Thread(target=run, name="reactor-run", daemon=True)
        watchdog_thread = threading.Thread(target=watchdog, daemon=True)
        thread.start()
        watchdog_thread.start()
        # Note: we don't join watchdog_thread here to avoid test pollution

        return thread

    def _assert_stopped(self, thread: threading.Thread) -> None:
        thread.join(self.STOP_TIMEOUT_SECONDS)
        self._assert_watchdog_did_not_fire(
            "reactor.run() did not return after stop() was called"
        )

    def _assert_watchdog_did_not_fire(self, message: str | None = None) -> None:
        assert self._watchdog_fired is not None
        assert not self._watchdog_fired.is_set(), (
            message or "reactor.run() only stopped because the watchdog forced it"
        )

    def test_stop_from_another_thread_stops_the_reactor(self) -> None:
        """Stopping the reactor from another thread must break `run_forever`.

        This is the path the signal handler takes, since `_signal_shutdown`
        calls `callFromThread(self.stop)`.
        """
        fired: list[str] = []
        self.reactor.addSystemEventTrigger(
            "before", "shutdown", lambda: fired.append("before")
        )
        self.reactor.addSystemEventTrigger(
            "during", "shutdown", lambda: fired.append("during")
        )
        self.reactor.addSystemEventTrigger(
            "after", "shutdown", lambda: fired.append("after")
        )

        # A running homeserver always has a background timer pending. A stop
        # request has to interrupt the wait for the next one, not queue behind
        # it.
        self.reactor.callLater(600, lambda: None)

        thread = self._run_reactor_on_thread()
        self.reactor.callFromThread(self.reactor.stop)
        # A second stop request must not fire the shutdown triggers again.
        self.reactor.callFromThread(self.reactor.stop)
        self._assert_stopped(thread)

        assert fired == ["before", "during", "after"]

    def test_sigterm_stops_the_reactor(self) -> None:
        """`reactor.run()` must return when the process is sent SIGTERM.

        `reactor.run()` is what applications start, so a process that
        cannot be stopped never flushes its database or fires its shutdown
        triggers.
        """
        shutdown_fired = threading.Event()
        self.reactor.addSystemEventTrigger("before", "shutdown", shutdown_fired.set)

        returned = threading.Event()
        watchdog_fired = threading.Event()
        self._watchdog_fired = watchdog_fired

        def watchdog() -> None:
            if not returned.wait(self.STOP_TIMEOUT_SECONDS):
                watchdog_fired.set()
                self.reactor.callFromThread(self.reactor.crash)

        watchdog_thread = threading.Thread(target=watchdog, daemon=True)
        watchdog_thread.start()

        self.reactor.callLater(600, lambda: None)

        sigterm = threading.Timer(0.1, os.kill, args=(os.getpid(), signal.SIGTERM))
        sigterm.start()
        # Note: we don't cancel sigterm to avoid test pollution

        try:
            # Installs the SIGINT and SIGTERM handlers, so this exercises the
            # real signal path.
            self.reactor.run()
        finally:
            returned.set()

        self._assert_watchdog_did_not_fire()
        assert shutdown_fired.is_set(), "the shutdown triggers did not fire on SIGTERM"

    def test_idle_reactor_does_not_poll(self) -> None:
        """A reactor with nothing scheduled must not busy-loop.

        Twisted delayed calls have to be driven somehow, but doing it with a
        repeating zero-delay timer burns a core for the life of the process.
        """
        ticks: list[None] = []
        original = self.reactor.runUntilCurrent

        def counting() -> None:
            ticks.append(None)
            original()

        self.reactor.runUntilCurrent = counting  # type: ignore[method-assign]

        thread = self._run_reactor_on_thread()
        # Let the reactor settle, then check it is not spinning.
        threading.Event().wait(0.2)
        self.reactor.callFromThread(self.reactor.stop)
        self._assert_stopped(thread)

        assert len(ticks) < 100, f"idle reactor polled {len(ticks)} times in 0.2s"

    def test_delayed_call_fires_while_the_loop_runs(self) -> None:
        """Delayed calls must be driven by the event loop, not by a poller."""
        ran: list[str] = []
        self.reactor.callLater(0.01, ran.append, "later")

        self.loop.run_until_complete(asyncio.sleep(0.05))

        assert ran == ["later"]

    def test_call_scheduled_from_a_delayed_call_fires(self) -> None:
        """Work that reschedules itself must not need a poll to be picked up."""
        ran: list[str] = []

        def outer() -> None:
            self.reactor.callLater(0, ran.append, "inner")

        self.reactor.callLater(0, outer)

        self.loop.run_until_complete(asyncio.sleep(0.05))

        assert ran == ["inner"]

    def test_cancelling_the_earliest_call_does_not_hold_up_the_next(self) -> None:
        """A cancelled call must not keep the timer pointed at its deadline."""
        ran: list[str] = []
        cancelled = self.reactor.callLater(0.01, ran.append, "cancelled")
        self.reactor.callLater(0.02, ran.append, "kept")
        cancelled.cancel()

        self.loop.run_until_complete(asyncio.sleep(0.1))

        assert ran == ["kept"]

    def test_iterate_runs_due_calls(self) -> None:
        """`iterate` is how trial steps a real reactor, so it must keep working."""
        ran: list[str] = []
        self.reactor.callLater(0, ran.append, "due")

        self.reactor.iterate(0.01)

        assert ran == ["due"]
