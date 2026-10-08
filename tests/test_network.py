"""Tests for IReactorUDP, IReactorUNIX, IReactorUNIXDatagram, IReactorMulticast."""

import asyncio
from typing import Any
from unittest.mock import MagicMock

import pytest
from twisted.internet import error
from twisted.internet.interfaces import IReactorUNIX

from txasyncio.asyncioreactor import AsyncioReactor


class TestCannotListenError:
    def test_listenUNIX_oserror(
        self, reactor: AsyncioReactor, loop: asyncio.AbstractEventLoop
    ) -> None:
        async def _raise(*args: Any, **kwargs: Any) -> None:
            raise OSError("Address already in use")

        loop.create_unix_server = _raise  # type: ignore[method-assign,assignment]
        with pytest.raises(error.CannotListenError, match="Address already in use"):
            reactor.listenUNIX("/tmp/test.sock", MagicMock())


class TestInterfaceCompliance:
    def test_provides_iunix(self, reactor: AsyncioReactor) -> None:
        assert IReactorUNIX.providedBy(reactor)
