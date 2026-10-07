"""Tests for IReactorTime."""

import pytest
from twisted.internet.interfaces import IReactorTime

from txasyncio.asyncioreactor import AsyncioReactor


class TestInterfaceCompliance:
    def test_provides_itime(self, reactor: AsyncioReactor) -> None:
        assert IReactorTime.providedBy(reactor)


class TestReactorTime:
    def test_callLater_fires(self, reactor: AsyncioReactor) -> None:
        results: list[int] = []

        def callback(n: int) -> None:
            results.append(n)
            reactor.crash()

        reactor.callWhenRunning(lambda: reactor.callLater(0, callback, 42))
        reactor.run(installSignalHandlers=False)
        assert results == [42]

    def test_callLater_negative_delay(self, reactor: AsyncioReactor) -> None:
        with pytest.raises(AssertionError):
            reactor.callLater(-1, lambda: None)

    def test_getDelayedCalls_empty(self, reactor: AsyncioReactor) -> None:
        assert reactor.getDelayedCalls() == []

    def test_getDelayedCalls_with_pending(self, reactor: AsyncioReactor) -> None:
        dc = reactor.callLater(10, lambda: None)
        calls = reactor.getDelayedCalls()
        assert dc in calls

    def test_delayed_call_cancel(self, reactor: AsyncioReactor) -> None:
        dc = reactor.callLater(10, lambda: None)
        dc.cancel()
        assert dc.cancelled

    def test_seconds_returns_float(self, reactor: AsyncioReactor) -> None:
        assert isinstance(reactor.seconds(), float)

    def test_callLater_ordering(self, reactor: AsyncioReactor) -> None:
        order: list[str] = []

        def start() -> None:
            reactor.callLater(0.03, lambda: order.append("a"))
            reactor.callLater(0.01, lambda: order.append("b"))
            reactor.callLater(0.02, lambda: order.append("c"))

            def check() -> None:
                if len(order) == 3:
                    reactor.crash()
                else:
                    reactor.callLater(0.01, check)

            reactor.callLater(0.05, check)

        reactor.callWhenRunning(start)
        reactor.run(installSignalHandlers=False)
        assert order == ["b", "c", "a"]
