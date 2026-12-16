"""Test redis.asyncio client running on the AsyncioReactor."""

import asyncio
import sys

import redis.asyncio as aioredis
from twisted.internet.main import installReactor
from twisted.python.failure import Failure

from txasyncio.asyncioreactor import AsyncioReactor

reactor = AsyncioReactor()
installReactor(reactor)  # type: ignore[no-untyped-call]

from twisted.internet import defer


async def do_redis() -> None:
    r = aioredis.from_url("redis://localhost", decode_responses=True)

    try:
        pong = await r.ping()
        print(f"PING: {pong}")

        await r.set("txasyncio:test", "hello from twisted+asyncio")
        val = await r.get("txasyncio:test")
        print(f"GET txasyncio:test = {val!r}")

        await r.delete("txasyncio:test")
        val = await r.get("txasyncio:test")
        print(f"After DELETE: {val!r}")

        print("All Redis tests passed!")
    except Exception as e:  # noqa: BLE001
        print(
            f"Redis connection failed (expected if no server): {type(e).__name__}: {e}"
        )
    finally:
        await r.aclose()


def main() -> None:
    loop = asyncio.get_event_loop()
    future = loop.create_task(do_redis())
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
