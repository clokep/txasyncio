"""Verify that startedConnecting is called by AsyncioConnector.connect().

Usage: python _scripts/verify_startedConnecting.py
"""

import socket
from unittest.mock import MagicMock

from twisted.internet.address import IPv4Address
from twisted.internet.protocol import ClientFactory, Protocol

from txasyncio._connectors import TCPConnector
from txasyncio._transports import AsyncioTransport
from txasyncio.asyncioreactor import AsyncioReactor


def test_startedConnecting() -> None:
    """Verify that AsyncioConnector.connect() calls factory.startedConnecting()."""

    reactor = AsyncioReactor()

    factory = ClientFactory()
    factory.protocol = Protocol
    factory.doStart = MagicMock(wraps=factory.doStart)  # type: ignore[method-assign]
    factory.startedConnecting = MagicMock()  # type: ignore[method-assign]

    connector = TCPConnector(
        IPv4Address("TCP", "localhost", 9999),
        factory,
        timeout=2,
        loop=reactor._loop,
    )
    connector.connect()

    # Check that startedConnecting was called
    factory.doStart.assert_called_once()
    factory.startedConnecting.assert_called_once()
    print("PASS: startedConnecting was called")
    print(f"  called with: {factory.startedConnecting.call_args}")

    # Clean up
    reactor._loop.stop()


def test_abortConnection() -> None:
    """Verify that AsyncioTransport.abortConnection() works."""

    mock_transport = MagicMock(spec=["close"])
    at = AsyncioTransport(mock_transport)
    at.abortConnection()
    mock_transport.close.assert_called_once()
    print("PASS: abortConnection() called transport.close()")


def test_loseWriteConnection() -> None:
    """Verify that AsyncioTransport.loseWriteConnection() works."""

    mock_transport = MagicMock(spec=["close"])
    at = AsyncioTransport(mock_transport)
    at.loseWriteConnection()
    mock_transport.close.assert_called_once()
    print("PASS: loseWriteConnection() called transport.close()")


def test_tcpNoDelay() -> None:
    """Verify that setTcpNoDelay/getTcpNoDelay work when a socket is available."""

    real_sock = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    mock_transport = MagicMock()
    mock_transport.get_extra_info.return_value = real_sock

    at = AsyncioTransport(mock_transport)

    # Default should be False (or whatever the socket default is)
    original = at.getTcpNoDelay()
    print(f"  original TCP_NODELAY: {original}")

    at.setTcpNoDelay(True)
    assert at.getTcpNoDelay() is True
    print("PASS: setTcpNoDelay(True) / getTcpNoDelay() == True")

    at.setTcpNoDelay(False)
    assert at.getTcpNoDelay() is False
    print("PASS: setTcpNoDelay(False) / getTcpNoDelay() == False")

    real_sock.close()


if __name__ == "__main__":
    test_startedConnecting()
    test_abortConnection()
    test_loseWriteConnection()
    test_tcpNoDelay()
    print("\nAll tests PASSED!")
