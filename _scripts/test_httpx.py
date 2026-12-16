"""Test httpx async HTTP client running on the AsyncioReactor."""

import asyncio
import sys

import httpx
from twisted.internet.main import installReactor
from twisted.python.failure import Failure

from txasyncio.asyncioreactor import AsyncioReactor

reactor = AsyncioReactor()
installReactor(reactor)  # type: ignore[no-untyped-call]

from twisted.internet import defer


async def do_request() -> None:
    async with httpx.AsyncClient() as client:
        resp = await client.get("https://httpbin.org/ip")
        print(f"Status: {resp.status_code}")
        print(f"Content-Type: {resp.headers.get('content-type')}")
        print(f"Body (first 200 chars): {resp.text[:200]}")


def main() -> None:
    loop = asyncio.get_event_loop()
    future = loop.create_task(do_request())
    d = defer.Deferred.fromFuture(future)

    def _done(result: None) -> None:
        reactor.stop()

    def _fail(failure: Failure) -> None:
        print(f"ERROR: {failure.getErrorMessage()}", file=sys.stderr)
        reactor.stop()

    d.addCallback(_done)
    d.addErrback(_fail)


reactor.callWhenRunning(main)
reactor.run()
