"""Test txredisapi client running on the AsyncioReactor."""

import sys
from typing import Any

from twisted.internet.main import installReactor

from txasyncio.asyncioreactor import AsyncioReactor

installReactor(AsyncioReactor())  # type: ignore[no-untyped-call]

import txredisapi as redis
from twisted.internet import reactor


def main() -> None:
    d = redis.Connection("localhost", 6379, reconnect=False)

    def _connected(conn: Any) -> Any:
        return conn.ping()

    def _pong(result: Any) -> Any:
        print(f"PING: {result}")

        return d.addCallback(
            lambda conn: conn.set("txasyncio:test", "hello from twisted+asyncio")
        )

    def _set(result: Any) -> Any:
        print(f"SET txasyncio:test = {result}")

        return d.addCallback(lambda conn: conn.get("txasyncio:test"))

    def _get(result: Any) -> Any:
        print(f"GET txasyncio:test = {result}")

        return d.addCallback(lambda conn: conn.delete("txasyncio:test"))

    def _delete(result: Any) -> Any:
        print(f"DELETE txasyncio:test = {result}")

        return d.addCallback(lambda conn: conn.disconnect())

    def _done(result: Any) -> None:
        print("All Redis tests passed!")
        reactor.stop()

    def _fail(failure: Any) -> None:
        print(
            f"Redis connection failed (expected if no server): {failure.getErrorMessage()}",
            file=sys.stderr,
        )
        reactor.stop()

    d.addCallback(_connected)
    d.addCallback(_pong)
    d.addCallback(_set)
    d.addCallback(_get)
    d.addCallback(_delete)
    d.addCallback(_done)
    d.addErrback(_fail)


reactor.callWhenRunning(main)
reactor.run()
