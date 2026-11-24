import asyncio
import socket
from typing import Literal

from twisted.internet.address import IPv4Address, IPv6Address
from twisted.internet.interfaces import ILoggingContext

# ---------------------------------------------------------------------------
# Logging and validation helpers
# ---------------------------------------------------------------------------


def _getLogPrefix(applicationObject: object) -> str:
    """Determine the log prefix for C{applicationObject}.

    Mirrors L{twisted.internet.abstract._LogOwner._getLogPrefix}: objects
    providing L{ILoggingContext} choose their own prefix, everything else is
    described by its class name.
    """
    if ILoggingContext.providedBy(applicationObject):
        return str(applicationObject.logPrefix())
    return type(applicationObject).__name__


def _dataMustBeBytes(obj: object) -> None:
    """Raise L{TypeError} unless C{obj} is L{bytes}.

    Mirrors L{twisted.internet.abstract._dataMustBeBytes}.
    """
    if not isinstance(obj, bytes):
        raise TypeError("Data must be bytes")


# ---------------------------------------------------------------------------
# Address helpers
# ---------------------------------------------------------------------------


def _address_from_sockaddr(
    sockaddr: tuple[str, int] | tuple[str, int, int, int] | None,
    protocol: Literal["TCP", "UDP"],
    default_host: str = "",
) -> IPv4Address | IPv6Address:
    """Build the appropriate address type from a socket address tuple."""
    if sockaddr is None:
        return IPv4Address(protocol, default_host, 0)
    if len(sockaddr) == 4:
        host = socket.getnameinfo(
            sockaddr, socket.NI_NUMERICHOST | socket.NI_NUMERICSERV
        )[0]
        return IPv6Address(protocol, host, sockaddr[1], sockaddr[2], sockaddr[3])
    return IPv4Address(protocol, sockaddr[0], sockaddr[1])


def _extract_port(server: asyncio.AbstractServer) -> int:
    """Extract the actual bound port from an asyncio server."""
    sockets: list[socket.socket] = server.sockets  # type: ignore[attr-defined]
    return int(sockets[0].getsockname()[1])
