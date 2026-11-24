"""
txasyncio reactor - asyncio-compatible Twisted reactor.

A single reactor class implementing IReactorCore, IReactorTime, and
IReactorTCP, bridging Twisted's protocol/transport model with asyncio's
native event loop.

Usage::

    from txasyncio.reactor.asyncioreactor import AsyncioReactor
    import asyncio

    loop = asyncio.new_event_loop()
    asyncio.set_event_loop(loop)
    reactor = AsyncioReactor()

    # Start the reactor
    reactor.run()

    # ... use reactor here ...
    reactor.stop()
"""

import asyncio
import functools
import os
import signal
import socket
import subprocess
import threading
from collections.abc import Callable, Coroutine, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from heapq import heapify, heappop, heappush
from types import FrameType
from typing import Any, AnyStr, TypeVar

from twisted.internet import abstract, defer, error, main
from twisted.internet._resolver import GAIResolver
from twisted.internet.address import IPv4Address, IPv6Address, UNIXAddress
from twisted.internet.base import (  # type: ignore[attr-defined]
    BlockingResolver,
    DelayedCall,
    _callWithLogger,
    _ComplexResolverSimplifier,
    _SimpleResolverComplexifier,
    _ThreePhaseEvent,
)
from twisted.internet.defer import Deferred
from twisted.internet.error import (
    UnsupportedAddressFamily,
    UnsupportedSocketType,
)
from twisted.internet.interfaces import (
    IAddress,
    IConnector,
    IHostnameResolver,
    IListeningPort,
    IMulticastTransport,
    IOpenSSLContextFactory,
    IProcessProtocol,
    IProcessTransport,
    IReactorCore,
    IReactorFDSet,
    IReactorMulticast,
    IReactorPluggableNameResolver,
    IReactorPluggableResolver,
    IReactorProcess,
    IReactorSocket,
    IReactorSSL,
    IReactorTCP,
    IReactorThreads,
    IReactorTime,
    IReactorUDP,
    IReactorUNIX,
    IReactorUNIXDatagram,
    IReadDescriptor,
    IResolverSimple,
    IWriteDescriptor,
)
from twisted.internet.protocol import (
    ClientFactory,
    ConnectedDatagramProtocol,
    DatagramProtocol,
    ServerFactory,
)
from twisted.internet.ssl import ClientContextFactory
from twisted.python.failure import Failure
from twisted.python.runtime import seconds as runtimeSeconds
from twisted.python.threadpool import ThreadPool
from zope.interface import implementer

from txasyncio._connectors import SSLConnector, TCPConnector, UNIXConnector
from txasyncio._helpers import _address_from_sockaddr, _extract_port
from txasyncio._ports import (
    MulticastListeningPort,
    UDPListeningPort,
    UNIXDatagramListeningPort,
    _listen,
)
from txasyncio._protocols import (
    AsyncioConnectedDatagramProtocol,
    AsyncioDatagramProtocol,
    AsyncioProtocol,
    AsyncioSSLProtocol,
    create_protocol_factory,
)
from txasyncio._ssl import _resolveServerSSLContext
from txasyncio._transports import AsyncioProcessTransport

T = TypeVar("T")


# ---------------------------------------------------------------------------
# Async-to-Sync helper
# ---------------------------------------------------------------------------


def _run_coroutine_on_running_loop(
    coroutine: Coroutine[Any, Any, T],
    loop: asyncio.AbstractEventLoop,
    timeout: float,
) -> T:
    """Run *coroutine* on *loop* from a callback on *loop*'s own thread.

    ``loop`` is already running in the current thread, so it cannot be blocked
    while waiting for the coroutine (that would deadlock the loop that has to
    schedule the coroutine).  Instead the loop is pumped re-entrantly until the
    coroutine's task completes.  A timer bounds the wait so that a coroutine
    which never completes cannot hang the caller forever.
    """
    task = loop.create_task(coroutine)
    run_once = getattr(loop, "_run_once", None)
    if run_once is None:  # pragma: no cover - exotic loop without _run_once
        # No way to pump this loop; fall back to the (potentially deadlocking)
        # thread-safe scheduling so at least the timeout applies.
        return asyncio.run_coroutine_threadsafe(coroutine, loop).result(timeout=timeout)

    timed_out = False

    def _on_timeout() -> None:
        nonlocal timed_out
        timed_out = True

    handle = loop.call_later(timeout, _on_timeout)
    try:
        while not task.done() and not timed_out:
            run_once()
    except BaseException:
        task.cancel()
        raise
    finally:
        handle.cancel()

    if not task.done():
        task.cancel()
        raise TimeoutError(f"coroutine did not complete within {timeout} seconds")
    return task.result()


def run_coroutine_sync(
    coroutine: Coroutine[Any, Any, T],
    timeout: float = 30,
    loop: asyncio.AbstractEventLoop | None = None,
) -> T:
    """
    Run the given coroutine synchronously.

    From https://stackoverflow.com/a/78911765

    If *loop* is provided and no loop is currently running, the coroutine is
    run on that loop (prevents cross-loop issues on Python 3.14+).
    When the loop IS running, the coroutine is scheduled on it via
    ``run_coroutine_threadsafe`` -- except when we are already on that loop's
    own thread, in which case the loop is pumped re-entrantly (blocking the
    loop thread on ``run_coroutine_threadsafe`` would deadlock it).
    """

    try:
        current_loop = asyncio.get_running_loop()
    except RuntimeError:
        if loop is not None:
            return loop.run_until_complete(coroutine)
        return asyncio.run(coroutine)

    if loop is not None and loop is current_loop and current_loop.is_running():
        return _run_coroutine_on_running_loop(coroutine, current_loop, timeout)

    if threading.current_thread() is threading.main_thread():
        if not current_loop.is_running():
            return current_loop.run_until_complete(coroutine)
        else:
            with ThreadPoolExecutor() as pool:
                future = pool.submit(run_in_new_loop, coroutine)
                return future.result(timeout=timeout)
    else:
        return asyncio.run_coroutine_threadsafe(coroutine, current_loop).result()


def run_in_new_loop(coroutine: Coroutine[Any, Any, T]) -> T:
    new_loop = asyncio.new_event_loop()
    asyncio.set_event_loop(new_loop)
    try:
        return new_loop.run_until_complete(coroutine)
    finally:
        new_loop.close()


def _inFilesystemNamespace(path: str) -> bool:
    """Check if path is in the filesystem namespace (not abstract)."""
    return not path or path[0] != "\0"


# ---------------------------------------------------------------------------
# Reactor
# ---------------------------------------------------------------------------


@implementer(
    IReactorCore,
    IReactorFDSet,
    IReactorMulticast,
    IReactorProcess,
    IReactorTime,
    IReactorTCP,
    IReactorUNIX,
    IReactorUNIXDatagram,
    IReactorUDP,
    IReactorThreads,
    IReactorSocket,
    IReactorSSL,
    IReactorPluggableNameResolver,
    IReactorPluggableResolver,
)
class AsyncioReactor:
    """An asyncio-based reactor implementing the core Twisted interfaces."""

    _stopped = True

    # IReactorPluggableResolver
    resolver: IResolverSimple = BlockingResolver()

    # IReactorPluggableNameResolver
    _nameResolver: IHostnameResolver

    def __init__(self, loop: asyncio.AbstractEventLoop | None = None) -> None:
        self._loop = loop or asyncio.new_event_loop()

        # IReactorCore
        self.running = False
        self._started = False
        self._justStopped = False
        self._startedBefore = False

        # System events
        self._eventTriggers: dict[str, _ThreePhaseEvent] = {}

        # Register core lifecycle triggers (mirrors ReactorBase.__init__)
        self.addSystemEventTrigger("during", "startup", self._reallyStartRunning)
        self.addSystemEventTrigger("during", "shutdown", self.crash)
        self.addSystemEventTrigger("during", "shutdown", self.disconnectAll)

        # IReactorTime – delayed call management
        self._pendingTimedCalls: list[DelayedCall] = []
        self._newTimedCalls: list[DelayedCall] = []
        self._cancellations = 0

        # A single asyncio timer, armed for the earliest pending delayed call.
        self._timer_handle: asyncio.TimerHandle | None = None

        # IReactorThreads
        self._threadpool: ThreadPool | None = None

        # IReactorPluggableNameResolver / IReactorPluggableResolver
        self._nameResolver = _SimpleResolverComplexifier(self.resolver)
        self.installNameResolver(GAIResolver(self, self.getThreadPool))

        # Signal handling
        self._saved_signals: dict[int, Any] = {}
        self._installSignalHandlers = False

    @property
    def nameResolver(self) -> IHostnameResolver:
        return self._nameResolver

    @nameResolver.setter
    def nameResolver(self, value: IHostnameResolver) -> None:
        self._nameResolver = value

    # ------------------------------------------------------------------
    # IReactorFDSet
    # ------------------------------------------------------------------

    # AsyncioReactor does not support low-level FD monitoring directly.
    # All I/O goes through asyncio's high-level APIs (create_connection,
    # create_server, etc.).  These stubs satisfy the interface contract
    # for trial and other code that queries IReactorFDSet but should
    # never be called with actual reader/writer objects.

    def addReader(self, reader: IReadDescriptor) -> None:
        raise NotImplementedError(
            "AsyncioReactor does not support addReader/addWriter; "
            "use connectTCP/listenTCP etc."
        )

    def addWriter(self, writer: IWriteDescriptor) -> None:
        raise NotImplementedError(
            "AsyncioReactor does not support addReader/addWriter; "
            "use connectTCP/listenTCP etc."
        )

    def removeReader(self, reader: IReadDescriptor) -> None:
        raise NotImplementedError(
            "AsyncioReactor does not support removeReader/removeWriter; "
            "use connectTCP/listenTCP etc."
        )

    def removeWriter(self, writer: IWriteDescriptor) -> None:
        raise NotImplementedError(
            "AsyncioReactor does not support removeReader/removeWriter; "
            "use connectTCP/listenTCP etc."
        )

    def removeAll(self) -> list[IReadDescriptor | IWriteDescriptor]:
        return []

    def getReaders(self) -> list[IReadDescriptor]:
        raise NotImplementedError(
            "AsyncioReactor does not support getReaders/getWriters"
        )

    def getWriters(self) -> list[IWriteDescriptor]:
        raise NotImplementedError(
            "AsyncioReactor does not support getReaders/getWriters"
        )

    # ------------------------------------------------------------------
    # IReactorTime
    # ------------------------------------------------------------------

    seconds = staticmethod(runtimeSeconds)

    def callLater(
        self,
        delay: float,
        callable: Callable[..., Any],
        *args: object,
        **kwargs: object,
    ) -> DelayedCall:
        assert delay >= 0, f"delay ({delay}) must be >= 0"
        delayed_call = DelayedCall(
            self.seconds() + delay,
            callable,
            args,
            kwargs,
            self._cancelCallLater,
            self._moveCallLaterSooner,
            seconds=self.seconds,
        )
        self._newTimedCalls.append(delayed_call)
        self._rearm_timer()
        return delayed_call

    def getDelayedCalls(self) -> list[DelayedCall]:
        return [
            x
            for x in (self._pendingTimedCalls + self._newTimedCalls)
            if not x.cancelled
        ]

    def _cancelCallLater(self, delayedCall: DelayedCall) -> None:
        self._cancellations += 1
        self._rearm_timer()

    def _moveCallLaterSooner(self, delayedCall: DelayedCall) -> None:
        heap = self._pendingTimedCalls
        try:
            pos = heap.index(delayedCall)
            elt = heap[pos]
            while pos != 0:
                parent = (pos - 1) // 2
                if heap[parent] <= elt:
                    break
                heap[pos] = heap[parent]
                pos = parent
            heap[pos] = elt
        except ValueError:
            pass
        self._rearm_timer()

    def _insertNewDelayedCalls(self) -> None:
        if not self._newTimedCalls:
            return
        for call in self._newTimedCalls:
            if call.cancelled:
                self._cancellations -= 1
            else:
                call.activate_delay()
                heappush(self._pendingTimedCalls, call)
        self._newTimedCalls = []

    def _earliest_pending_call(self) -> DelayedCall | None:
        """The next delayed call to run, or None if nothing is scheduled.

        Cancelled calls are discarded as they reach the head of the heap, so
        that they never hold up the call behind them.
        """
        while self._pendingTimedCalls and self._pendingTimedCalls[0].cancelled:
            heappop(self._pendingTimedCalls)
            self._cancellations -= 1
        if not self._pendingTimedCalls:
            return None
        return self._pendingTimedCalls[0]

    def _rearm_timer(self) -> None:
        """Point the event loop at the earliest pending delayed call.

        Callable from any thread. `loop.call_at` is not thread-safe, so when we
        are not on the event loop the work is queued onto it instead.
        """
        try:
            running = asyncio.get_running_loop()
        except RuntimeError:
            running = None

        if running is self._loop:
            self._reschedule_timer()
        else:
            self._loop.call_soon_threadsafe(self._reschedule_timer)

    def _reschedule_timer(self) -> None:
        """Arm a single asyncio timer for the earliest pending delayed call.

        Must run on the event loop thread. There is no timer to arm when
        nothing is scheduled, so an idle reactor does no work at all.
        """
        self._insertNewDelayedCalls()

        if self._timer_handle is not None:
            self._timer_handle.cancel()
            self._timer_handle = None

        call = self._earliest_pending_call()
        if call is None:
            return

        # `DelayedCall` tracks deadlines in wall-clock time, but `loop.call_at`
        # is monotonic, so convert the remaining delay into loop time.
        when = max(0.0, call.time - self.seconds())
        self._timer_handle = self._loop.call_at(
            self._loop.time() + when, self._run_due_calls
        )

    def _run_due_calls(self) -> None:
        """Run the calls that are due, then re-arm for whatever is next."""
        self._timer_handle = None
        self.runUntilCurrent()

        if self._stopped:
            # `runUntilCurrent` fired the shutdown triggers, and `crash` has
            # already stopped the event loop.
            return

        self._reschedule_timer()

    # ------------------------------------------------------------------
    # IReactorCore
    # ------------------------------------------------------------------

    def run(self, installSignalHandlers: bool = True) -> None:
        # Refuse reentrant or restarted reactors instead of nesting asyncio's
        # run_forever() (which blocks and breaks the caller's expectations).
        if self._started:
            raise error.ReactorAlreadyRunning()
        if self._startedBefore:
            raise error.ReactorNotRestartable()

        self._started = True
        self._stopped = False
        # Signal handlers are installed in _reallyStartRunning, in the "during"
        # startup phase.
        self._installSignalHandlers = installSignalHandlers
        asyncio.set_event_loop(self._loop)

        self.fireSystemEvent("startup")

        self._reschedule_timer()

        try:
            self._loop.run_forever()
        finally:
            self._signals_uninstall()

        # The loop can stop while asyncio tasks are mid-flight (e.g. a
        # connection whose server-side handshake never got to resume because
        # the reactor was stopped from a protocol callback).  Twisted treats
        # those connections as aborted at shutdown, so cancel and finalize
        # them now while the loop is still open.  Left alone, they would be
        # destroyed while still pending when the loop later closes, which
        # asyncio warns about ("Task was destroyed but it is pending!") and
        # which can additionally raise while closing the loop.
        pending = asyncio.all_tasks(self._loop)
        if pending:
            for task in pending:
                task.cancel()
            self._loop.run_until_complete(
                asyncio.gather(*pending, return_exceptions=True)
            )

    def _signals_install(self) -> None:
        signals_to_handle = [signal.SIGINT, signal.SIGTERM]
        for sig in signals_to_handle:
            self._saved_signals[sig] = signal.getsignal(sig)
            signal.signal(sig, self._signal_shutdown)

    def _signals_uninstall(self) -> None:
        for sig, handler in self._saved_signals.items():
            signal.signal(sig, handler)
        self._saved_signals.clear()

    def _signal_shutdown(self, signum: int, frame: FrameType | None) -> None:
        self.callFromThread(self.stop)

    def stop(self) -> None:
        if not self._started:
            raise error.ReactorNotRunning()
        if self._stopped:
            return  # Already stopping/stopped
        self._stopped = True
        self._justStopped = True
        self._startedBefore = True
        # The event loop may be sitting in a `select` waiting for the next
        # delayed call, so a Twisted delayed call alone would not be noticed
        # until then. Queue directly onto the loop instead: that drains the
        # due calls, runs the shutdown triggers, and lets `crash` stop
        # `run_forever`.
        self._loop.call_soon_threadsafe(self._run_due_calls)

    def crash(self) -> None:
        self._started = False
        self.running = False
        self.addSystemEventTrigger("during", "startup", self._reallyStartRunning)
        if self._threadpool is not None:
            self._threadpool.stop()
            self._threadpool = None
        self._loop.stop()

    def iterate(self, delay: float = 0.0) -> None:
        self.runUntilCurrent()
        self._reschedule_timer()
        self._loop.run_until_complete(asyncio.sleep(delay))

    def runUntilCurrent(self) -> None:
        self._insertNewDelayedCalls()

        now = self.seconds()
        while self._pendingTimedCalls and self._pendingTimedCalls[0].time <= now:
            call = heappop(self._pendingTimedCalls)
            if call.cancelled:
                self._cancellations -= 1
                continue
            if call.delayed_time > 0.0:
                call.activate_delay()
                heappush(self._pendingTimedCalls, call)
                continue
            call.called = 1
            call.func(*call.args, **call.kw)

        if (
            self._cancellations > 50
            and self._cancellations > len(self._pendingTimedCalls) >> 1
        ):
            self._cancellations = 0
            self._pendingTimedCalls = [
                x for x in self._pendingTimedCalls if not x.cancelled
            ]
            heapify(self._pendingTimedCalls)

        if self._justStopped:
            self._justStopped = False
            self.fireSystemEvent("shutdown")

    def timeout(self) -> float | None:
        call = self._earliest_pending_call()
        if call is None:
            return None
        delay = call.time - self.seconds()
        return max(0, min(2147483, delay))

    def fireSystemEvent(self, eventType: str) -> None:
        event = self._eventTriggers.get(eventType)
        if event is not None:
            event.fireEvent()

    def addSystemEventTrigger(
        self,
        phase: str,
        eventType: str,
        callable: Callable[..., Any],
        *args: object,
        **kwargs: object,
    ) -> Any:
        if eventType not in self._eventTriggers:
            self._eventTriggers[eventType] = _ThreePhaseEvent()
        return (
            eventType,
            self._eventTriggers[eventType].addTrigger(phase, callable, *args, **kwargs),
        )

    def removeSystemEventTrigger(self, triggerID: Any) -> None:
        eventType, handle = triggerID
        self._eventTriggers[eventType].removeTrigger(handle)

    def callWhenRunning(
        self, callable: Callable[..., Any], *args: object, **kwargs: object
    ) -> Any | None:
        if self.running:
            callable(*args, **kwargs)
            return None
        return self.addSystemEventTrigger("after", "startup", callable, *args, **kwargs)

    def _reallyStartRunning(self) -> None:
        self.running = True
        if self._installSignalHandlers:
            self._signals_install()

    def resolve(
        self, name: str, timeout: Sequence[int] = (1, 3, 11, 45)
    ) -> Deferred[str]:
        if not name:
            return defer.succeed("0.0.0.0")
        if abstract.isIPAddress(name) or abstract.isIPv6Address(name):
            return defer.succeed(name)

        if self.resolver is not None:
            return self.resolver.getHostByName(name, timeout)

        async def _resolve() -> str:
            results = await self._loop.getaddrinfo(name, None)
            if results:
                return str(results[0][4][0])
            return name

        return defer.Deferred.fromCoroutine(_resolve())

    # ------------------------------------------------------------------
    # IReactorTCP
    # ------------------------------------------------------------------

    def listenTCP(
        self,
        port: int,
        factory: ServerFactory,
        backlog: int = 50,
        interface: str = "",
    ) -> IListeningPort:
        is_ipv6 = abstract.isIPv6Address(interface)

        if is_ipv6:
            twisted_address: IAddress = IPv6Address("TCP", interface, port)
        else:
            twisted_address = IPv4Address("TCP", interface, port)

        protocol_factory = create_protocol_factory(factory, twisted_address)

        if interface == "::":
            # Binding to '::' with an IPv6 socket normally only accepts IPv6
            # connections (IPV6_V6ONLY=1).  Twisted expects dual-stack so IPv4
            # connections also reach the port.  We create a single socket with
            # IPV6_V6ONLY=0 so both IPv4 and IPv6 connections arrive on the
            # same port.
            sock = socket.socket(socket.AF_INET6, socket.SOCK_STREAM)
            try:
                sock.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 0)
            except OSError:
                # Platform does not support clearing IPV6_V6ONLY — fall back
                # to creating two separate sockets (one per family).
                try:
                    server = run_coroutine_sync(
                        self._loop.create_server(
                            protocol_factory,
                            "",
                            port,
                            backlog=backlog,
                            family=socket.AF_UNSPEC,
                        ),
                        loop=self._loop,
                    )
                except TimeoutError:
                    raise
                except OSError as e:
                    raise error.CannotListenError(interface, port, e)  # type: ignore[no-untyped-call]
                except Exception:
                    raise
                actual_port = _extract_port(server)
                twisted_address = IPv6Address("TCP", interface, actual_port)
                return _listen(server, twisted_address, factory, self._loop)

            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.setblocking(False)
            sock.bind(("::", port))
            actual_port = sock.getsockname()[1]
            sock.listen(backlog)

            try:
                server = run_coroutine_sync(
                    self._loop.create_server(protocol_factory, sock=sock),
                    loop=self._loop,
                )
            except TimeoutError:
                raise
            except OSError as e:
                raise error.CannotListenError(interface, port, e)  # type: ignore[no-untyped-call]
            except Exception:
                raise

            twisted_address = IPv6Address("TCP", interface, actual_port)
        else:
            server_host = interface or None
            try:
                server = run_coroutine_sync(
                    self._loop.create_server(
                        protocol_factory,
                        server_host,
                        port,
                        backlog=backlog,
                        family=socket.AF_UNSPEC,
                    ),
                    loop=self._loop,
                )
            except TimeoutError:
                raise
            except OSError as e:
                raise error.CannotListenError(interface, port, e)  # type: ignore[no-untyped-call]
            except Exception:
                raise

            actual_port = _extract_port(server)
            if is_ipv6:
                twisted_address = IPv6Address("TCP", interface, actual_port)
            else:
                twisted_address = IPv4Address("TCP", interface, actual_port)

        return _listen(server, twisted_address, factory, self._loop)

    def connectTCP(  # type: ignore[override]
        self,
        host: str,
        port: int,
        factory: ClientFactory,
        timeout: float = 30.0,
        bindAddress: tuple[str, int] | None = None,
    ) -> IConnector:
        if abstract.isIPv6Address(host):
            twisted_address: IAddress = IPv6Address("TCP", host, port)
        else:
            twisted_address = IPv4Address("TCP", host, port)

        connector = TCPConnector(
            twisted_address,  # type: ignore[arg-type]
            factory,
            timeout,
            self._loop,
            bindAddress,
        )
        connector.connect()
        return connector

    # ------------------------------------------------------------------
    # IReactorUNIX
    # ------------------------------------------------------------------

    def listenUNIX(  # type: ignore[override]
        self,
        address: str,
        factory: ServerFactory,
        backlog: int = 50,
        mode: int = 0o666,
        wantPID: bool = False,
    ) -> IListeningPort:
        twisted_address = UNIXAddress(address)
        protocol_factory = create_protocol_factory(factory, twisted_address)

        try:
            server = run_coroutine_sync(
                self._loop.create_unix_server(
                    protocol_factory,
                    path=address,
                    backlog=backlog,
                ),
                loop=self._loop,
            )
        except TimeoutError:
            raise
        except OSError as e:
            raise error.CannotListenError(str, 0, e)  # type: ignore[no-untyped-call]
        except Exception:
            raise

        return _listen(server, twisted_address, factory, self._loop, portType="UNIX")

    def connectUNIX(
        self,
        address: str,
        factory: ClientFactory,
        timeout: float = 30.0,
        checkPID: bool = False,
    ) -> IConnector:
        twisted_address = UNIXAddress(address)
        connector = UNIXConnector(twisted_address, factory, timeout, self._loop)
        connector.connect()
        return connector

    # ------------------------------------------------------------------
    # IReactorUDP
    # ------------------------------------------------------------------

    def listenUDP(
        self,
        port: int,
        protocol: DatagramProtocol,
        interface: str = "",
        maxPacketSize: int = 8192,
    ) -> IListeningPort:
        twisted_protocol = protocol
        is_ipv6 = abstract.isIPv6Address(interface)
        addr = interface or ("::" if is_ipv6 else "0.0.0.0")

        asyncio_proto = AsyncioDatagramProtocol(twisted_protocol)

        if interface == "::":
            sock = socket.socket(socket.AF_INET6, socket.SOCK_DGRAM)
            try:
                sock.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 0)
            except OSError:
                sock.close()
                transport, _protocol = run_coroutine_sync(
                    self._loop.create_datagram_endpoint(
                        lambda: asyncio_proto,
                        local_addr=(addr, port),
                    ),
                    loop=self._loop,
                )
                assert isinstance(transport, asyncio.DatagramTransport)
                udp_port = UDPListeningPort(
                    transport, twisted_protocol, port, interface
                )
                udp_port.startListening()
                return udp_port

            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.bind(("::", port))
            transport, _protocol = run_coroutine_sync(
                self._loop.create_datagram_endpoint(lambda: asyncio_proto, sock=sock),
                loop=self._loop,
            )
        else:
            transport, _protocol = run_coroutine_sync(
                self._loop.create_datagram_endpoint(
                    lambda: asyncio_proto,
                    local_addr=(addr, port),
                ),
                loop=self._loop,
            )
        assert isinstance(transport, asyncio.DatagramTransport)

        udp_port = UDPListeningPort(transport, twisted_protocol, port, interface)
        udp_port.startListening()
        return udp_port

    # ------------------------------------------------------------------
    # IReactorMulticast
    # ------------------------------------------------------------------

    def listenMulticast(
        self,
        port: int,
        protocol: DatagramProtocol,
        interface: str = "",
        maxPacketSize: int = 8192,
        listenMultiple: bool = False,
    ) -> IMulticastTransport:
        twisted_protocol = protocol
        is_ipv6 = abstract.isIPv6Address(interface)
        addr = interface or ("::" if is_ipv6 else "0.0.0.0")

        sock_family = socket.AF_INET6 if is_ipv6 else socket.AF_INET
        sock = socket.socket(sock_family, socket.SOCK_DGRAM)
        sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
        if listenMultiple and hasattr(socket, "SO_REUSEPORT"):
            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEPORT, 1)
        sock.bind((addr, port))

        asyncio_proto = AsyncioDatagramProtocol(twisted_protocol)
        transport, _protocol = run_coroutine_sync(
            self._loop.create_datagram_endpoint(
                lambda: asyncio_proto,
                sock=sock,
            ),
            loop=self._loop,
        )
        assert isinstance(transport, asyncio.DatagramTransport)

        mc_port = MulticastListeningPort(
            transport, twisted_protocol, port, interface, self, sock
        )
        mc_port.startListening()
        return mc_port

    # ------------------------------------------------------------------
    # IReactorSocket
    # ------------------------------------------------------------------

    def adoptStreamPort(
        self,
        fileDescriptor: int,
        addressFamily: socket.AddressFamily,
        factory: ServerFactory,
    ) -> IListeningPort:
        supported_families = {socket.AF_INET, socket.AF_INET6}
        if hasattr(socket, "AF_UNIX"):
            supported_families.add(socket.AF_UNIX)
        if addressFamily not in supported_families:
            raise UnsupportedAddressFamily(addressFamily)

        porthandle = socket.fromfd(fileDescriptor, addressFamily, socket.SOCK_STREAM)
        try:
            sockname = porthandle.getsockname()
        except OSError:
            raise UnsupportedSocketType(addressFamily, socket.SOCK_STREAM)

        if addressFamily == socket.AF_UNIX:
            twisted_address: IAddress = UNIXAddress(sockname)

            server = run_coroutine_sync(
                self._loop.create_unix_server(
                    create_protocol_factory(factory, twisted_address),
                    sock=porthandle,
                ),
                loop=self._loop,
            )
        elif addressFamily in (socket.AF_INET, socket.AF_INET6):
            twisted_address = _address_from_sockaddr(sockname, "TCP", sockname[0])

            server = run_coroutine_sync(
                self._loop.create_server(
                    create_protocol_factory(factory, twisted_address),
                    sock=porthandle,
                ),
                loop=self._loop,
            )
        else:
            raise UnsupportedAddressFamily(addressFamily)

        port_type = "UNIX" if addressFamily == socket.AF_UNIX else "TCP"
        return _listen(server, twisted_address, factory, self._loop, portType=port_type)

    def adoptStreamConnection(
        self,
        fileDescriptor: int,
        addressFamily: socket.AddressFamily,
        factory: ServerFactory,
    ) -> None:
        supported_families = {socket.AF_INET, socket.AF_INET6}
        if hasattr(socket, "AF_UNIX"):
            supported_families.add(socket.AF_UNIX)
        if addressFamily not in supported_families:
            raise UnsupportedAddressFamily(addressFamily)

        sock = socket.fromfd(fileDescriptor, addressFamily, socket.SOCK_STREAM)
        try:
            peer = sock.getpeername()
        except OSError:
            raise UnsupportedSocketType(addressFamily, socket.SOCK_STREAM)

        if addressFamily in (socket.AF_INET, socket.AF_INET6):
            twisted_address: IAddress = _address_from_sockaddr(peer, "TCP", peer[0])
        elif addressFamily == socket.AF_UNIX:
            twisted_address = UNIXAddress(peer)
        else:
            raise UnsupportedAddressFamily(addressFamily)

        twisted_protocol = factory.buildProtocol(twisted_address)
        if twisted_protocol is None:
            sock.close()
            return

        def protocol_factory() -> AsyncioProtocol:
            return AsyncioProtocol(twisted_protocol)

        if addressFamily == socket.AF_UNIX:
            run_coroutine_sync(
                self._loop.create_unix_connection(
                    protocol_factory,
                    sock=sock,
                ),
                loop=self._loop,
            )
        else:
            run_coroutine_sync(
                self._loop.create_connection(
                    protocol_factory,
                    sock=sock,
                ),
                loop=self._loop,
            )

    def adoptDatagramPort(
        self,
        fileDescriptor: int,
        addressFamily: socket.AddressFamily,
        protocol: DatagramProtocol,
        maxPacketSize: int = 8192,
    ) -> IListeningPort:
        if addressFamily not in (socket.AF_INET, socket.AF_INET6):
            raise UnsupportedAddressFamily(addressFamily)

        skt = socket.fromfd(fileDescriptor, addressFamily, socket.SOCK_DGRAM)
        try:
            sockname = skt.getsockname()
        except OSError:
            raise UnsupportedSocketType(addressFamily, socket.SOCK_DGRAM)

        asyncio_proto = AsyncioDatagramProtocol(protocol)
        transport, _protocol = run_coroutine_sync(
            self._loop.create_datagram_endpoint(
                lambda: asyncio_proto,
                sock=skt,
            ),
            loop=self._loop,
        )
        assert isinstance(transport, asyncio.DatagramTransport)

        interface = sockname[0] if addressFamily == socket.AF_INET else ""
        udp_port = UDPListeningPort(transport, protocol, sockname[1], interface)
        udp_port.startListening()
        return udp_port

    # ------------------------------------------------------------------
    # IReactorUNIXDatagram
    # ------------------------------------------------------------------

    def listenUNIXDatagram(
        self,
        address: str,
        protocol: DatagramProtocol,
        maxPacketSize: int = 8192,
        mode: int = 0o666,
    ) -> IListeningPort:
        asyncio_proto = AsyncioDatagramProtocol(protocol)
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        try:
            sock.bind(address)
            if _inFilesystemNamespace(address):
                os.chmod(address, mode)
            transport, _protocol = run_coroutine_sync(
                self._loop.create_datagram_endpoint(
                    lambda: asyncio_proto,
                    sock=sock,
                ),
                loop=self._loop,
            )
        except TimeoutError:
            sock.close()
            raise
        except OSError as e:
            sock.close()
            raise error.CannotListenError(str, 0, e)  # type: ignore[no-untyped-call]

        assert isinstance(transport, asyncio.DatagramTransport)

        unix_port = UNIXDatagramListeningPort(transport, protocol, address, mode)
        unix_port.startListening()
        return unix_port

    def connectUNIXDatagram(  # type: ignore[override]
        self,
        address: str,
        protocol: ConnectedDatagramProtocol,
        maxPacketSize: int = 8192,
        mode: int = 0o666,
        bindAddress: str | None = None,
    ) -> IListeningPort:
        asyncio_proto = AsyncioConnectedDatagramProtocol(protocol)
        sock = socket.socket(socket.AF_UNIX, socket.SOCK_DGRAM)
        try:
            if bindAddress is not None:
                sock.bind(bindAddress)
                if _inFilesystemNamespace(bindAddress):
                    os.chmod(bindAddress, mode)
            sock.connect(address)
            transport, _protocol = run_coroutine_sync(
                self._loop.create_datagram_endpoint(
                    lambda: asyncio_proto,
                    sock=sock,
                ),
                loop=self._loop,
            )
        except TimeoutError:
            sock.close()
            raise
        except OSError as e:
            sock.close()
            raise error.CannotListenError(str, 0, e)  # type: ignore[no-untyped-call]

        assert isinstance(transport, asyncio.DatagramTransport)

        unix_port = UNIXDatagramListeningPort(transport, protocol, address, mode)
        unix_port.startListening()
        return unix_port

    # ------------------------------------------------------------------
    # IReactorThreads
    # ------------------------------------------------------------------

    def getThreadPool(self) -> ThreadPool:
        if self._threadpool is None:
            self._threadpool = ThreadPool()
            # Start the pool lazily, only once the reactor actually runs
            # (mirrors twisted.internet.base.ReactorBase._initThreadPool).
            # Starting it eagerly spawns non-daemon worker threads that are
            # never stopped (and block interpreter shutdown) for reactors
            # that are created but never run.
            self.callWhenRunning(self._threadpool.start)
        return self._threadpool

    def suggestThreadPoolSize(self, size: int) -> None:
        self.getThreadPool().adjustPoolsize(maxthreads=size)

    def callFromThread(
        self, callable: Callable[..., Any], *args: object, **kwargs: object
    ) -> None:
        partial = functools.partial(callable, *args, **kwargs)
        self._loop.call_soon_threadsafe(partial)

    def callInThread(
        self, callable: Callable[..., Any], *args: object, **kwargs: object
    ) -> None:
        self.getThreadPool().callInThread(callable, *args, **kwargs)

    # threadpool and _stopThreadPool are not declared in IReactorThreads, but trial
    # assumes they exist, see twisted/trial/util.py.
    @property
    def threadpool(self) -> ThreadPool | None:
        return self._threadpool

    def _stopThreadPool(self) -> None:
        if self._threadpool is not None:
            self._threadpool.stop()
            self._threadpool = None

    # ------------------------------------------------------------------
    # IReactorPluggableNameResolver
    # ------------------------------------------------------------------

    def installNameResolver(self, resolver: IHostnameResolver) -> IHostnameResolver:
        old = self._nameResolver
        self._nameResolver = resolver
        self.resolver = _ComplexResolverSimplifier(resolver)
        return old

    # ------------------------------------------------------------------
    # IReactorPluggableResolver
    # ------------------------------------------------------------------

    def installResolver(self, resolver: IResolverSimple) -> IResolverSimple:
        old = self.resolver
        self.resolver = resolver
        self._nameResolver = _SimpleResolverComplexifier(resolver)
        return old

    # ------------------------------------------------------------------
    # IReactorProcess
    # ------------------------------------------------------------------

    def spawnProcess(
        self,
        processProtocol: IProcessProtocol,
        executable: bytes | str,
        args: Sequence[bytes | str] = (),
        env: Mapping[AnyStr, AnyStr] | None = None,
        path: None | bytes | str = None,
        uid: int | None = None,
        gid: int | None = None,
        usePTY: bool = False,
        childFDs: Mapping[int, int | str] | None = None,
    ) -> IProcessTransport:
        if usePTY:
            raise NotImplementedError("usePTY is not supported")
        if uid is not None:
            raise NotImplementedError("uid is not supported")
        if gid is not None:
            raise NotImplementedError("gid is not supported")

        if childFDs is None:
            childFDs = {0: "w", 1: "r", 2: "r"}
        child_fds_dict: dict[int, int | str] = dict(childFDs)

        stdin = subprocess.PIPE if 0 in childFDs and childFDs.get(0) == "w" else None
        stdout = subprocess.PIPE if 1 in childFDs and childFDs.get(1) == "r" else None
        stderr = subprocess.PIPE if 2 in childFDs and childFDs.get(2) == "r" else None

        pass_fds = [fd for fd, target in childFDs.items() if isinstance(target, int)]

        subprocess_kwargs: dict[str, Any] = {
            "stdin": stdin,
            "stdout": stdout,
            "stderr": stderr,
            "cwd": path,
        }
        if env is not None:
            subprocess_kwargs["env"] = dict(env)
        if pass_fds:
            subprocess_kwargs["pass_fds"] = pass_fds

        coro = asyncio.create_subprocess_exec(
            executable,
            *args,
            **subprocess_kwargs,
        )

        process = run_coroutine_sync(coro, loop=self._loop)
        return AsyncioProcessTransport(
            self, self._loop, processProtocol, process, child_fds_dict
        )

    # ------------------------------------------------------------------
    # IReactorSSL
    # ------------------------------------------------------------------

    def connectSSL(  # type: ignore[override]
        self,
        host: str,
        port: int,
        factory: ClientFactory,
        contextFactory: ClientContextFactory,
        timeout: float = 30.0,
        bindAddress: tuple[str, int] | None = None,
    ) -> IConnector:
        if abstract.isIPv6Address(host):
            twisted_address: IAddress = IPv6Address("TCP", host, port)
        else:
            twisted_address = IPv4Address("TCP", host, port)

        connector = SSLConnector(
            twisted_address,  # type: ignore[arg-type]
            factory,
            contextFactory,
            timeout,
            self._loop,
            bindAddress,
        )
        connector.connect()
        return connector

    def listenSSL(  # type: ignore[override]
        self,
        port: int,
        factory: ServerFactory,
        contextFactory: IOpenSSLContextFactory,
        backlog: int = 50,
        interface: str = "",
    ) -> IListeningPort:
        sslContext = _resolveServerSSLContext(contextFactory)
        is_ipv6 = abstract.isIPv6Address(interface)

        if is_ipv6:
            twisted_address: IAddress = IPv6Address("TCP", interface, port)
        else:
            twisted_address = IPv4Address("TCP", interface, port)

        protocol_factory = create_protocol_factory(
            factory, twisted_address, AsyncioSSLProtocol
        )

        if interface == "::":
            sock = socket.socket(socket.AF_INET6, socket.SOCK_STREAM)
            try:
                sock.setsockopt(socket.IPPROTO_IPV6, socket.IPV6_V6ONLY, 0)
            except OSError:
                try:
                    server = run_coroutine_sync(
                        self._loop.create_server(
                            protocol_factory,
                            "",
                            port,
                            backlog=backlog,
                            ssl=sslContext,
                            family=socket.AF_UNSPEC,
                        ),
                        loop=self._loop,
                    )
                except TimeoutError:
                    raise
                except OSError as e:
                    raise error.CannotListenError(interface, port, e)  # type: ignore[no-untyped-call]
                except Exception:
                    raise
                actual_port = _extract_port(server)
                twisted_address = IPv6Address("TCP", interface, actual_port)
                return _listen(
                    server, twisted_address, factory, self._loop, portType="TLS"
                )

            sock.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
            sock.setblocking(False)
            sock.bind(("::", port))
            actual_port = sock.getsockname()[1]
            sock.listen(backlog)

            try:
                server = run_coroutine_sync(
                    self._loop.create_server(
                        protocol_factory, sock=sock, ssl=sslContext
                    ),
                    loop=self._loop,
                )
            except TimeoutError:
                raise
            except OSError as e:
                raise error.CannotListenError(interface, port, e)  # type: ignore[no-untyped-call]
            except Exception:
                raise

            twisted_address = IPv6Address("TCP", interface, actual_port)
        else:
            server_host = interface or None
            try:
                server = run_coroutine_sync(
                    self._loop.create_server(
                        protocol_factory,
                        server_host,
                        port,
                        backlog=backlog,
                        ssl=sslContext,
                        family=socket.AF_UNSPEC,
                    ),
                    loop=self._loop,
                )
            except TimeoutError:
                raise
            except OSError as e:
                raise error.CannotListenError(interface, port, e)  # type: ignore[no-untyped-call]
            except Exception:
                raise

            actual_port = _extract_port(server)
            if is_ipv6:
                twisted_address = IPv6Address("TCP", interface, actual_port)
            else:
                twisted_address = IPv4Address("TCP", interface, actual_port)

        return _listen(server, twisted_address, factory, self._loop, portType="TLS")

    # _uninstallHandler is not declared in IReactorCore, but the reactor tests
    # assume it exists, see src/twisted/internet/test/reactormixins.py.
    _uninstallHandler = _signals_uninstall

    # disconnectAll is not declared in IReactorFDSet, but the reactor tests
    # assume it exists, see src/twisted/internet/test/reactormixins.py.
    def disconnectAll(self) -> None:
        """Disconnect every reader and writer in the system."""
        for reader in self.removeAll():
            _callWithLogger(  # type: ignore[no-untyped-call]
                reader,
                reader.connectionLost,
                Failure(main.CONNECTION_LOST),  # type: ignore[no-untyped-call]
            )
