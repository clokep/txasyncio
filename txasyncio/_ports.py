import asyncio

from twisted.internet.defer import Deferred
from twisted.internet.interfaces import (
    IAddress,
    IListeningPort,
)
from twisted.internet.protocol import ServerFactory
from zope.interface import implementer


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
