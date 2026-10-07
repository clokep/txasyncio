"""Shared fixtures for txasyncio interface tests."""

import asyncio
from collections.abc import Generator

import pytest

from txasyncio.asyncioreactor import AsyncioReactor


@pytest.fixture
def loop() -> Generator[asyncio.AbstractEventLoop, None, None]:
    new_loop = asyncio.new_event_loop()
    yield new_loop
    new_loop.close()


@pytest.fixture
def reactor(loop: asyncio.AbstractEventLoop) -> Generator[AsyncioReactor, None, None]:
    reactor = AsyncioReactor(loop)
    yield reactor
    # Stop the threadpool this reactor created (if any), so a leaked pool
    # cannot keep the process alive after the session ends.  Safe to call
    # on a reactor that never ran: the pool is simply never started.
    reactor._stopThreadPool()
