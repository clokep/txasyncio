"""Tests for ``IListeningPort`` behaviour on the asyncio reactor.

``IListeningPort.stopListening`` returns a Deferred that fires once listening
has stopped.  asyncio's ``Server.close()`` closes the listening sockets
synchronously, so that Deferred must fire immediately -- it must *not* wait for
already-accepted connections to finish, because those belong to their own
transports and Twisted's contract for ``stopListening`` is only about the
listening socket.
"""

from typing import cast

from twisted.internet.address import IPv4Address
from twisted.internet.defer import Deferred
from twisted.internet.interfaces import IListeningPort
from twisted.internet.protocol import ClientFactory, Protocol, ServerFactory
from twisted.python.failure import Failure

from txasyncio.asyncioreactor import AsyncioReactor


class TestStopListening:
    """``stopListening()`` must not be gated on accepted connections."""

    def test_fires_while_connections_active(self, reactor: AsyncioReactor) -> None:
        """The Deferred fires while an accepted connection is still open."""
        accepted: Deferred[None] = Deferred()
        # Set by whichever of the two callbacks runs first; asserted afterwards
        # so the ordering during shutdown cannot produce a false pass.
        fired_early: list[bool] = []
        stop_type: list[str] = []
        ports: list[IListeningPort] = []
        errors: list[BaseException] = []

        class ServerProtocol(Protocol):
            def connectionMade(self) -> None:
                if not accepted.called:
                    accepted.callback(None)

        def record_error(failure: Failure) -> Failure:
            if failure.value is not None:
                errors.append(failure.value)
            return failure

        # The client deliberately never disconnects: the server keeps its side
        # of the connection open for the whole test.
        factory = ServerFactory()
        factory.protocol = ServerProtocol
        client_factory = ClientFactory()
        client_factory.protocol = Protocol

        def on_fired(_result: object) -> None:
            if not fired_early:
                fired_early.append(True)
                reactor.callLater(0, reactor.stop)

        def do_stop(_accepted: object) -> None:
            try:
                stop_d = ports[0].stopListening()
            except BaseException as exc:  # noqa: BLE001 - recorded for the assert
                errors.append(exc)
                reactor.callLater(0, reactor.stop)
                return
            stop_type.append(type(stop_d).__name__)
            if isinstance(stop_d, Deferred):
                stop_d.addCallback(on_fired)
                stop_d.addErrback(record_error)
            else:
                fired_early.append(False)
                reactor.callLater(0, reactor.stop)

        def watchdog() -> None:
            if not fired_early:
                fired_early.append(False)
            reactor.stop()

        def start() -> None:
            # asyncio swallows exceptions raised from loop callbacks, so record
            # them explicitly rather than letting the test hang and report a
            # misleading timeout.
            try:
                port = reactor.listenTCP(0, factory, interface="127.0.0.1")
                ports.append(port)
                address = cast(IPv4Address, port.getHost())
                reactor.connectTCP("127.0.0.1", address.port, client_factory)
                accepted.addCallback(do_stop)
                accepted.addErrback(record_error)
                reactor.callLater(3, watchdog)
            except BaseException as exc:  # noqa: BLE001 - recorded for the assert
                errors.append(exc)
                reactor.callLater(0, reactor.stop)

        reactor.callLater(0, start)
        reactor.run(installSignalHandlers=False)

        assert fired_early == [True], (
            "stopListening() Deferred must fire while accepted connections "
            "are still open, not only once they have disconnected"
        )
        # The Deferred contract from IListeningPort must be preserved.
        assert stop_type == ["Deferred"], "stopListening() must return a Deferred"
        assert errors == []
