# txasyncio

txasyncio provides a Twisted reactor that runs on top of asyncio's event loop, bridging Twisted's protocol/transport
model with asyncio's native event loop.

This differs from the built-in `twisted.internet.asyncioreactor.AsyncioSelectorReactor` as that inherits from the
`PosixReactorBase` and lets Twisted drive the event loop instead of having asyncio drive the event loop with a
Twisted-compatible interface.

## Interface Summary

| Interface | Status | Details                                       |
|-----------|--------|-----------------------------------------------|
| IReactorCore | ❌ Not supported | |
| IReactorDaemonize | ❌ Not supported | `beforeDaemonize`/`afterDaemonize` not applicable |
| IReactorFDSet | ❌ Not supported | |
| IReactorMulticast | ❌ Not implemented | |
| IReactorPluggableNameResolver | ❌ Not implemented | |
| IReactorPluggableResolver | ❌ Not implemented | |
| IReactorProcess | ❌ Not implemented | |
| IReactorSocket | ❌ Not implemented | |
| IReactorSSL | ❌ Not implemented | |
| IReactorTCP | ❌ Not implemented | |
| IReactorThreads | ❌ Not implemented | |
| IReactorTime | ❌ Not supported | |
| IReactorUDP | ❌ Not implemented | |
| IReactorUNIX | ❌ Not implemented | |
| IReactorUNIXDatagram | ❌ Not implemented | |
| IReactorWin32Events | ❌ Not supported | Not applicable, platform-specific |

- ✅ **Full**: All methods implemented with correct signatures
- ⚠️ **Partial**: Core method works; some parameters/methods raise or are no-ops
- ⚠️ **Stub**: Interface declared but methods raise; exists only for framework compatibility (e.g., trial)
- ❌ **Not supported**: Feature not available in asyncio (e.g., SSL clients, UDP connect)

## Credits

Based on Twisted's reactor interface and inspiration from https://github.com/twisted/twisted/issues/9968 and
https://github.com/twisted/twisted/issues/9967
