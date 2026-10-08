import abc
import asyncio
import socket
from collections.abc import Callable
from typing import Generic, TypeVar

from twisted.internet.address import IPv4Address, IPv6Address, UNIXAddress
from twisted.internet.interfaces import (
    IAddress,
    IConnector,
)
from twisted.internet.protocol import ClientFactory
from twisted.python.failure import Failure
from zope.interface import implementer

from txasyncio._protocols import create_protocol_factory

A = TypeVar("A", bound=IAddress)


@implementer(IConnector)
class AsyncioConnector(abc.ABC, Generic[A]):
    """Wraps an asyncio outgoing connection as an IConnector."""

    def __init__(
        self,
        address: A,
        factory: ClientFactory,
        timeout: float,
        loop: asyncio.AbstractEventLoop,
    ) -> None:
        self._address = address
        self._factory = factory
        self._timeout = timeout
        self._loop = loop
        self._transport: asyncio.Transport | None = None
        self._connecting = False

    def stopConnecting(self) -> None:
        if self._connecting and self._transport is not None:
            self._transport.close()
            self._connecting = False

    def disconnect(self) -> None:
        if self._transport is not None:
            self._transport.close()
        self._connecting = False

    def connect(self) -> None:
        self._connecting = True
        self._factory.doStart()  # type: ignore[no-untyped-call]
        self._factory.startedConnecting(self)

        coro = self._create_connection(
            create_protocol_factory(self._factory, self._address)
        )

        future = self._loop.create_task(coro)
        future.add_done_callback(self._connection_made)

    @abc.abstractmethod
    async def _create_connection(
        self, factory: Callable[[], asyncio.Protocol]
    ) -> tuple[asyncio.Transport, asyncio.Protocol]:
        raise NotImplementedError()

    def _connection_made(
        self, future: asyncio.Future[tuple[asyncio.Transport, asyncio.Protocol]]
    ) -> None:
        self._connecting = False
        try:
            transport, _ = future.result()
            self._transport = transport
        except Exception as exc:  # noqa: BLE001
            self._factory.clientConnectionFailed(self, Failure(exc))  # type: ignore[no-untyped-call]

    def getDestination(self) -> IAddress:
        return self._address


class TCPConnector(AsyncioConnector[IPv4Address | IPv6Address]):
    """Wraps an asyncio outgoing TCP connection as an IConnector."""

    def __init__(
        self,
        address: IPv4Address | IPv6Address,
        factory: ClientFactory,
        timeout: float,
        loop: asyncio.AbstractEventLoop,
        bindAddress: tuple[str, int] | None = None,
    ) -> None:
        super().__init__(address, factory, timeout, loop)
        self._bindAddress = bindAddress

    async def _create_connection(
        self, factory: Callable[[], asyncio.Protocol]
    ) -> tuple[asyncio.Transport, asyncio.Protocol]:
        return await self._loop.create_connection(
            factory,
            self._address.host,
            self._address.port,
            local_addr=self._bindAddress,
            family=socket.AF_INET6 if isinstance(self._address, IPv6Address) else 0,
        )


class UNIXConnector(AsyncioConnector[UNIXAddress]):
    """Wraps an asyncio outgoing UNIX connection as an IConnector."""

    async def _create_connection(
        self, factory: Callable[[], asyncio.Protocol]
    ) -> tuple[asyncio.Transport, asyncio.Protocol]:
        address = (
            self._address.name.decode() if self._address.name is not None else None
        )
        return await self._loop.create_unix_connection(factory, address)
