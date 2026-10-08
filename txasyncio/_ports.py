import asyncio
import socket
import struct
import sys

from twisted.internet._multicast import _maybeResolve
from twisted.internet.address import IPv4Address, IPv6Address, UNIXAddress
from twisted.internet.defer import Deferred
from twisted.internet.error import MulticastJoinError
from twisted.internet.interfaces import (
    IAddress,
    IListeningPort,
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
from zope.interface import implementer

from txasyncio._helpers import _address_from_sockaddr


@implementer(IListeningPort)
class ListeningPort:
    """Wraps an asyncio server as an IListeningPort."""

    def __init__(
        self,
        server: asyncio.AbstractServer,
        address: IAddress,
        factory: ServerFactory,
    ) -> None:
        self._server = server
        self._address = address
        self._factory = factory

    def startListening(self) -> None:
        self._factory.doStart()  # type: ignore[no-untyped-call]

    def stopListening(self) -> Deferred[None] | None:
        self._server.close()
        self._factory.doStop()  # type: ignore[no-untyped-call]
        return None

    def getHost(self) -> IAddress:
        return self._address


@implementer(IListeningPort, IUDPTransport)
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

    def startListening(self) -> None:
        self._protocol.makeConnection(self)

    def stopListening(self) -> Deferred[None] | None:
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


@implementer(IListeningPort, IMulticastTransport)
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

    def startListening(self) -> None:
        self._protocol.makeConnection(self)

    def stopListening(self) -> Deferred[None] | None:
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
