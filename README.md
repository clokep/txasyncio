# txasyncio

txasyncio provides a Twisted reactor that runs on top of asyncio's event loop, bridging Twisted's protocol/transport
model with asyncio's native event loop.

This differs from the built-in `twisted.internet.asyncioreactor.AsyncioSelectorReactor` as that inherits from the
`PosixReactorBase` and lets Twisted drive the event loop instead of having asyncio drive the event loop with a
Twisted-compatible interface.

## Interface Summary

| Interface | Status | Details                                       |
|-----------|--------|-----------------------------------------------|
| IReactorCore | ✅ Full | |
| IReactorDaemonize | ❌ Not supported | `beforeDaemonize`/`afterDaemonize` not applicable |
| IReactorFDSet | ⚠️ Stub | Interface declared for trial compatibility; methods raise `NotImplementedError` |
| IReactorMulticast | ❌ Not implemented | |
| IReactorPluggableNameResolver | ⚠️ Partial | The name resolver is unused by asyncio |
| IReactorPluggableResolver | ⚠️ Partial | The name resolver is unused by asyncio |
| IReactorProcess | ⚠️ Partial | Some parameters are not supported |
| IReactorSocket | ❌ Not implemented | |
| IReactorSSL | ❌ Not implemented | |
| IReactorTCP | ⚠️ Partial | `bindAddress` has edge cases |
| IReactorThreads | ✅ Full | Via ThreadPool (`callInThread`/`callFromThread`) |
| IReactorTime | ✅ Full | |
| IReactorUDP | ❌ Not implemented | |
| IReactorUNIX | ⚠️ Partial | `mode`/`wantPID`/`checkPID` ignored |
| IReactorUNIXDatagram | ❌ Not implemented | |
| IReactorWin32Events | ❌ Not supported | Not applicable, platform-specific |

- ✅ **Full**: All methods implemented with correct signatures
- ⚠️ **Partial**: Core method works; some parameters/methods raise or are no-ops
- ⚠️ **Stub**: Interface declared but methods raise; exists only for framework compatibility (e.g., trial)
- ❌ **Not supported**: Feature not available in asyncio (e.g., SSL clients, UDP connect)

## Installation

```bash
pip install -U txasyncio
```

**Requirements:** Python 3.11+

## Quick Start

```python
"""Example: Running an asyncio app with a Twisted reactor."""

import asyncio

import httpx

from txasyncio.asyncioreactor import AsyncioReactor

from twisted.internet.main import installReactor


async def main():
    async def request():
        async with httpx.AsyncClient() as client:
            resp = await client.get("https://api.github.com")
            return resp.text[:100]

    content = await request()
    print("Got:", content)


def main_entry():
    event_loop = asyncio.new_event_loop()
    reactor = AsyncioReactor(event_loop)
    installReactor(reactor)

    event_loop.run_until_complete(main())


if __name__ == "__main__":
    main_entry()
```

## Testing

Run all the tests with:

```bash
python -m pytest
```

Or a single test with:

```bash
pytest tests/test_reactor.py -v
```

### Linting & Type Checking

Ruff & mypy are used for linting/type checking:

```bash
./lint.sh
```

## Credits

Based on Twisted's reactor interface and asyncio compatibility with contributions from the asyncio community.

See https://github.com/twisted/twisted/issues/9968 and https://github.com/twisted/twisted/issues/9967
