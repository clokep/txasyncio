import asyncio
import os
import socket
import struct
import sys
from collections.abc import Iterable
from typing import cast

from twisted.internet import defer
from twisted.internet._multicast import _maybeResolve
from twisted.internet.address import IPv4Address, IPv6Address, UNIXAddress
from twisted.internet.defer import Deferred
from twisted.internet.error import MulticastJoinError
from twisted.internet.interfaces import (
    IAddress,
    IListeningPort,
    ILoggingContext,
    IMulticastTransport,
    IReactorCore,
    IUDPTransport,
    IUNIXDatagramTransport,
)
from twisted.internet.protocol import (
    ConnectedDatagramProtocol,
    DatagramProtocol,
    ServerFactory,
)
from twisted.python import log
from zope.interface import implementer

from txasyncio._helpers import _address_from_sockaddr, _getLogPrefix
from txasyncio._protocols import AsyncioDatagramProtocol


@implementer(IListeningPort)
class ListeningPort:
    """Wraps an asyncio server as an IListeningPort."""

    def __init__(
        self,
        server: asyncio.AbstractServer,
        address: IAddress,
        factory: ServerFactory,
        loop: asyncio.AbstractEventLoop,
        portType: str = "TCP",
    ) -> None:
        self._server = server
        self._address = address
        self._factory = factory
        self._loop = loop
        self._portType = portType
        self.connected = True

    def startListening(self) -> None:
        if isinstance(self._address, UNIXAddress):
            description = repr(_describe_port(self._address))
        else:
            description = _describe_port(self._address)
        prefix = _getLogPrefix(self._factory)
        if self._portType == "TLS":
            prefix = f"{prefix} (TLS)"
        log.msg(f"{prefix} starting on {description}")
        self._factory.doStart()  # type: ignore[no-untyped-call]

    def stopListening(self) -> Deferred[None] | None:
        if not self.connected:
            return None
        self.connected = False
        self._server.close()
        description = _describe_port(self._address)
        log.msg(f"({self._portType} Port {description} Closed)")
        self._factory.doStop()  # type: ignore[no-untyped-call]
        # ``Server.close()`` closes the listening sockets synchronously, so
        # listening has already stopped by the time it returns.
        # ``Server.wait_closed()`` is deliberately not used here: on Python
        # 3.13+ it also waits for every *accepted* connection to finish, which
        # makes ``stopListening`` hang until unrelated clients disconnect
        # (``IListeningPort.stopListening`` only promises that listening has
        # stopped, not that existing connections are gone).
        return defer.succeed(None)

    def getHost(self) -> IAddress:
        return self._address


def _describe_port(address: IAddress) -> str:
    """Return the address text used in port start/stop log messages."""
    if isinstance(address, UNIXAddress):
        return os.fsdecode(address.name or b"")
    return str(cast(IPv4Address | IPv6Address, address).port)


def _listen(
    server: asyncio.AbstractServer,
    address: IAddress,
    factory: ServerFactory,
    loop: asyncio.AbstractEventLoop,
    portType: str = "TCP",
) -> ListeningPort:
    """Create a L{ListeningPort} and start listening on it.

    Mirrors Twisted's ``listen*`` implementations, which call
    ``startListening()`` on the newly created port so that the factory gets
    started and the standard "starting on" message is logged.
    """
    port = ListeningPort(server, address, factory, loop, portType)
    port.startListening()
    return port


@implementer(IListeningPort, IUDPTransport, ILoggingContext)
class UDPListeningPort:
    """Wraps an asyncio datagram endpoint as an IListeningPort + IUDPTransport."""

    def __init__(
        self,
        transport: asyncio.DatagramTransport,
        protocol: DatagramProtocol,
        port: int,
        interface: str,
    ) -> None:
        self._transport = transport
        self._protocol = protocol
        self._port = port
        self._interface = interface
        self.connected = True
        # asyncio binds port 0 to an ephemeral port; report the real one.
        sockname = transport.get_extra_info("sockname")
        if sockname is not None:
            self._port = int(sockname[1])
        asyncio_protocol = transport.get_protocol()
        if isinstance(asyncio_protocol, AsyncioDatagramProtocol):
            asyncio_protocol.setLogContext(self)

    def logPrefix(self) -> str:
        return f"{_getLogPrefix(self._protocol)} (UDP)"

    def startListening(self) -> None:
        log.msg(f"{_getLogPrefix(self._protocol)} starting on {self._port}")
        self._protocol.makeConnection(self)

    def stopListening(self) -> Deferred[None] | None:
        if self.connected:
            log.msg(f"(UDP Port {self._port} Closed)")
        self.connected = False
        self._transport.close()
        return None

    def getHost(self) -> IPv4Address | IPv6Address:
        return _address_from_sockaddr(
            self._transport.get_extra_info("sockname"), "UDP", self._interface or ""
        )

    def __repr__(self) -> str:
        return f"<{self._protocol.__class__} on {self._port}>"

    # IUDPTransport
    def write(self, datagram: bytes, addr: tuple[str, int] | None = None) -> None:
        if addr is not None:
            self._transport.sendto(datagram, addr)
        else:
            self._transport.sendto(datagram)

    def writeSequence(
        self, datagrams: Iterable[bytes], addr: tuple[str, int] | None = None
    ) -> None:
        self.write(b"".join(datagrams), addr)

    def connect(self, host: str, port: int) -> None:
        raise NotImplementedError("UDP connect is not supported on asyncio")

    def setBroadcastAllowed(self, enabled: bool) -> None:
        self._transport.get_protocol()

    def getBroadcastAllowed(self) -> bool:
        return False

    def loseConnection(self) -> None:
        self.stopListening()


@implementer(IListeningPort, IMulticastTransport, ILoggingContext)
class MulticastListeningPort:
    """Wraps an asyncio datagram endpoint as an IMulticastTransport + IListeningPort."""

    def __init__(
        self,
        transport: asyncio.DatagramTransport,
        protocol: DatagramProtocol,
        port: int,
        interface: str,
        reactor: IReactorCore,
        sock: socket.socket,
    ) -> None:
        self._transport = transport
        self._protocol = protocol
        self._port = port
        self._interface = interface
        self._reactor = reactor
        self.connected = True

        self._sock = sock
        self.addressFamily: socket.AddressFamily = sock.family

        asyncio_protocol = transport.get_protocol()
        if isinstance(asyncio_protocol, AsyncioDatagramProtocol):
            asyncio_protocol.setLogContext(self)

    def logPrefix(self) -> str:
        return f"{_getLogPrefix(self._protocol)} (UDP)"

    def startListening(self) -> None:
        log.msg(f"{_getLogPrefix(self._protocol)} starting on {self._port}")
        self._protocol.makeConnection(self)

    def stopListening(self) -> Deferred[None] | None:
        if self.connected:
            log.msg(f"(UDP Port {self._port} Closed)")
        self.connected = False
        self._transport.close()
        return None

    def getHost(self) -> IPv4Address | IPv6Address:
        return _address_from_sockaddr(
            self._transport.get_extra_info("sockname"), "UDP", self._interface or ""
        )

    # IUDPTransport
    def write(self, datagram: bytes, addr: tuple[str, int] | None = None) -> None:
        if addr is not None:
            self._transport.sendto(datagram, addr)
        else:
            self._transport.sendto(datagram)

    def connect(self, host: str, port: int) -> None:
        raise NotImplementedError("UDP connect is not supported on asyncio")

    def setBroadcastAllowed(self, enabled: bool) -> None:
        self._transport.get_protocol()

    def getBroadcastAllowed(self) -> bool:
        return False

    def loseConnection(self) -> None:
        self.stopListening()

    # IMulticastTransport helpers
    def _addrpack(self, addr: str) -> bytes:
        try:
            return socket.inet_pton(self.addressFamily, addr)
        except OSError:
            raise MulticastJoinError(
                f"invalid address literal for {socket.AddressFamily(self.addressFamily).name}: {addr!r}"
            )

    @property
    def _ipproto(self) -> int:
        return (
            socket.IPPROTO_IP
            if self.addressFamily == socket.AF_INET
            else socket.IPPROTO_IPV6
        )

    @property
    def _multiloop(self) -> int:
        return (
            socket.IP_MULTICAST_LOOP
            if self.addressFamily == socket.AF_INET
            else socket.IPV6_MULTICAST_LOOP
        )

    @property
    def _multiif(self) -> int:
        return (
            socket.IP_MULTICAST_IF
            if self.addressFamily == socket.AF_INET
            else socket.IPV6_MULTICAST_IF
        )

    @property
    def _joingroup(self) -> int:
        return (
            socket.IP_ADD_MEMBERSHIP
            if self.addressFamily == socket.AF_INET
            else socket.IPV6_JOIN_GROUP
        )

    @property
    def _leavegroup(self) -> int:
        return (
            socket.IP_DROP_MEMBERSHIP
            if self.addressFamily == socket.AF_INET
            else socket.IPV6_LEAVE_GROUP
        )

    # IMulticastTransport
    def getOutgoingInterface(self) -> str | int:
        blen = 0x4 if self.addressFamily == socket.AF_INET else 0x10
        ipproto = self._ipproto
        multiif = self._multiif
        i = self._sock.getsockopt(ipproto, multiif, blen)
        if self.addressFamily == socket.AF_INET6:
            return int.from_bytes(i, sys.byteorder)
        return socket.inet_ntop(self.addressFamily, i)

    def setOutgoingInterface(self, addr: str | int) -> Deferred[int]:
        async def _impl() -> int:
            if self.addressFamily == socket.AF_INET:
                assert isinstance(addr, str)
                i: bytes | int = self._addrpack(
                    await _maybeResolve(self._reactor, addr)
                )
            else:
                assert isinstance(addr, int)
                i = addr
            self._sock.setsockopt(self._ipproto, self._multiif, i)
            return 1

        return Deferred.fromCoroutine(_impl())

    def getLoopbackMode(self) -> bool:
        return bool(self._sock.getsockopt(self._ipproto, self._multiloop))

    def setLoopbackMode(self, mode: bool) -> None:
        self._sock.setsockopt(self._ipproto, self._multiloop, int(bool(mode)))

    def getTTL(self) -> int:
        return self._sock.getsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL)

    def setTTL(self, ttl: int) -> None:
        bttl = struct.pack("B", ttl)
        self._sock.setsockopt(socket.IPPROTO_IP, socket.IP_MULTICAST_TTL, bttl)

    def joinGroup(self, addr: str, interface: str = "") -> Deferred[None]:
        return self._joinleave(addr, interface, True)

    def leaveGroup(self, addr: str, interface: str = "") -> Deferred[None]:
        return self._joinleave(addr, interface, False)

    def _joinleave(self, addr: str, interface: str, join: bool) -> Deferred[None]:
        cmd = self._joingroup if join else self._leavegroup
        if not interface:
            interface = "0.0.0.0" if self.addressFamily == socket.AF_INET else "::"

        async def impl() -> None:
            resaddr = await _maybeResolve(self._reactor, addr)
            resif = await _maybeResolve(self._reactor, interface)

            packaddr = self._addrpack(resaddr)
            packif = self._addrpack(resif)
            try:
                self._sock.setsockopt(self._ipproto, cmd, packaddr + packif)
            except OSError as e:
                raise MulticastJoinError(addr, interface, *e.args) from e

        return Deferred.fromCoroutine(impl())


@implementer(IListeningPort, IUNIXDatagramTransport)
class UNIXDatagramListeningPort:
    """Wraps an asyncio datagram transport on a UNIX socket as an IListeningPort."""

    def __init__(
        self,
        transport: asyncio.DatagramTransport,
        protocol: DatagramProtocol | ConnectedDatagramProtocol,
        address: str,
        mode: int,
    ) -> None:
        self._transport = transport
        self._protocol = protocol
        self._address = address
        self._mode = mode
        self.connected = True

    def startListening(self) -> None:
        self._protocol.makeConnection(self)  # type: ignore[arg-type]

    def stopListening(self) -> Deferred[None] | None:
        self.connected = False
        self._transport.close()
        return None

    def getHost(self) -> UNIXAddress:
        return UNIXAddress(self._address)

    def write(self, datagram: bytes, addr: str | None = None) -> None:
        if addr is not None:
            self._transport.sendto(datagram, addr)
        else:
            self._transport.sendto(datagram)

    def connect(self, host: str, port: int) -> None:
        raise NotImplementedError("connect is not supported on datagram UNIX ports")

    def setBroadcastAllowed(self, enabled: bool) -> None:
        pass

    def getBroadcastAllowed(self) -> bool:
        return False

    def loseConnection(self) -> None:
        self.stopListening()
