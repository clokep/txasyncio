"""Test Twisted HTTP Agent running on the AsyncioReactor."""

import sys

from twisted.internet.defer import Deferred
from twisted.internet.main import installReactor
from twisted.python.failure import Failure
from twisted.web.iweb import IResponse

from txasyncio.asyncioreactor import AsyncioReactor

installReactor(AsyncioReactor())  # type: ignore[no-untyped-call]

from twisted.internet import reactor
from twisted.web.client import Agent, readBody


def main() -> None:
    agent = Agent(reactor)  # type: ignore[no-untyped-call]
    d = agent.request(b"GET", b"http://httpbin.org/ip")

    def _response(response: IResponse) -> Deferred[bytes]:
        print(f"Status: {response.code}")
        return readBody(response)

    def _body(body: bytes) -> None:
        print(f"Body (first 200 chars): {body[:200]!r}")
        reactor.stop()

    def _fail(failure: Failure) -> None:
        print(f"ERROR: {failure.getErrorMessage()}", file=sys.stderr)
        reactor.stop()

    d.addCallback(_response)
    d.addCallback(_body)  # type: ignore[call-overload]
    d.addErrback(_fail)


reactor.callWhenRunning(main)
reactor.run()
