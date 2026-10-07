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
def reactor(loop: asyncio.AbstractEventLoop) -> AsyncioReactor:
    return AsyncioReactor(loop)
