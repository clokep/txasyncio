"""Test dnspython async resolver running on the AsyncioReactor."""

import asyncio
import sys

import dns.asyncresolver
from twisted.internet.main import installReactor
from twisted.python.failure import Failure

from txasyncio.asyncioreactor import AsyncioReactor

reactor = AsyncioReactor()
installReactor(reactor)  # type: ignore[no-untyped-call]

from twisted.internet import defer


async def do_resolve() -> None:
    resolver = dns.asyncresolver.Resolver()

    answers = await resolver.resolve("example.com", "A")
    print("example.com A records:")
    for rdata in answers:
        print(f"  {rdata}")

    mx = await resolver.resolve("example.com", "MX")
    print("example.com MX records:")
    for rdata in mx:
        print(f"  {rdata.exchange} (priority {rdata.preference})")


def main() -> None:
    loop = asyncio.get_event_loop()
    future = loop.create_task(do_resolve())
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
