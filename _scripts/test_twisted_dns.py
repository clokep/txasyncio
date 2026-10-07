"""Test twisted.names DNS resolver running on the AsyncioReactor."""

import sys

from twisted.internet import defer
from twisted.internet.main import installReactor
from twisted.names.dns import RRHeader
from twisted.python.failure import Failure

from txasyncio.asyncioreactor import AsyncioReactor

installReactor(AsyncioReactor())  # type: ignore[no-untyped-call]

from twisted.internet import reactor
from twisted.names import client as dns_client


def main() -> None:
    d = dns_client.lookupAddress("example.com")  # type: ignore[no-untyped-call]
    d2 = dns_client.lookupMailExchange("example.com")  # type: ignore[no-untyped-call]

    def _result(records: tuple[RRHeader, RRHeader, RRHeader]) -> None:
        answer_records, _auth_records, _add_records = records
        print("example.com A records:")
        for record in answer_records:  # type: ignore[attr-defined]
            print(f"  {record}")

    def _mx(records: tuple[RRHeader, RRHeader, RRHeader]) -> None:
        answer_records, _auth_records, _add_records = records
        print("example.com MX records:")
        for record in answer_records:  # type: ignore[attr-defined]
            print(f"  {record}")

        reactor.stop()

    def _fail(failure: Failure) -> None:
        print(f"ERROR: {failure.getErrorMessage()}", file=sys.stderr)
        reactor.stop()

    d.addCallback(_result)
    d2.addCallback(_mx)

    d3 = defer.DeferredList((d, d2))
    d3.addErrback(_fail)


reactor.callWhenRunning(main)
reactor.run()
