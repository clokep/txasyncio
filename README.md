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
| IReactorMulticast | ✅ Full | |
| IReactorPluggableNameResolver | ⚠️ Partial | The name resolver is unused by asyncio |
| IReactorPluggableResolver | ⚠️ Partial | The name resolver is unused by asyncio |
| IReactorProcess | ⚠️ Partial | Some parameters are not supported |
| IReactorSocket | ✅ Full | |
| IReactorSSL | ⚠️ Partial | best-effort context conversion; see SSL caveats |
| IReactorTCP | ⚠️ Partial | `bindAddress` has edge cases |
| IReactorThreads | ✅ Full | Via ThreadPool (`callInThread`/`callFromThread`) |
| IReactorTime | ✅ Full | |
| IReactorUDP | ✅ Full | |
| IReactorUNIX | ⚠️ Partial | `mode`/`wantPID`/`checkPID` ignored |
| IReactorUNIXDatagram | ✅ Full | |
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

## SSL/TLS caveats

`listenSSL` and `connectSSL` translate Twisted `IOpenSSLContextFactory`
instances into stdlib `ssl.SSLContext` objects for asyncio.

The factory must expose its certificate material as either
`certificateFileName`/`privateKeyFileName` or `certificate`/`privateKey`.
Twisted's `DefaultOpenSSLContextFactory` and `CertificateOptions` do this;
custom factories need to expose the same attributes. `extraCertChain` is
included when present.

Other settings are converted on a best-effort basis. CA certs (`caCerts`),
explicit ciphers (`acceptableCiphers`), ALPN protocols, TLS version bounds,
and DH parameters are copied when the factory exposes them. Settings with no
stdlib equivalent — verification depth, `trustRoot` verification callbacks,
session/ticket flags, and `fixBrokenPeers` — are ignored.

If peer verification is enabled but the factory does not expose CA certs as
`caCerts`, conversion fails with `TypeError` rather than silently producing a
context that cannot verify anything. In particular, `CertificateOptions`
configured with `trustRoot` alone is not supported: expose the same trust
anchors as `caCerts` instead. Hostname checking is not configured by pyOpenSSL
factories and is left disabled.

## Testing

Run all the tests with:

```bash
python -m pytest
```

Or a single test with:

```bash
pytest tests/test_reactor.py -v
```

### Twisted's generic reactor tests

txasyncio ships a Twisted plugin (`twisted/plugins/txasyncio_plugin.py`), so trial
can install it with `-r txasyncio` just like Twisted's own reactors. The package
must be installed (e.g. `pip install -e .`) for Twisted's plugin system to find
it — verify with:

```bash
python -m twisted.trial --help-reactors    # should list `txasyncio`
```

The plugin also monkey-patches the `ReactorBuilder` so that the tests will run against
the txasyncio reactor. Run any `ReactorBuilder`-based test module against it. To run them all:

```bash
```bash
python -m twisted.trial -r txasyncio \
    twisted.internet.test.test_core \
    twisted.internet.test.test_time \
    twisted.internet.test.test_threads \
    twisted.internet.test.test_socket \
    twisted.internet.test.test_stdio \
    twisted.internet.test.test_tcp \
    twisted.internet.test.test_udp \
    twisted.internet.test.test_unix \
    twisted.internet.test.test_tls \
    twisted.internet.test.test_newtls \
    twisted.internet.test.test_process \
    twisted.internet.test.test_kqueuereactor \
    twisted.internet.test.test_asyncioreactor \
    twisted.internet.test.test_reactormixins \
    twisted.internet.test.test_cfreactor \
    twisted.internet.test.test_gireactor \
    twisted.internet.test.test_win32events
```


Current status (macOS, Twisted 26.4):

- `twisted.internet.test.test_core` — all 14 txasyncio tests pass
- `twisted.internet.test.test_time` — all txasyncio tests pass (other reactors skip
  on macOS)
- Some modules need Twisted's test dependencies (e.g. `test_tcp` requires
  `pyhamcrest`), and suites that drive file descriptors directly expect a working
  `IReactorFDSet` — `addReader`/`addWriter` are `NotImplementedError` stubs here
  (see the interface table above), so those will fail.

Current status:

| Module | Result |
| --- | --- |
| `test_core` | ✅ |
| `test_time` | ✅ |
| `test_threads` | ✅ |
| `test_socket` | ✅ |
| `test_kqueuereactor` | ✅ |
| `test_reactormixins` | ✅ |
| `test_stdio` | ⚠️ — uses the unimplemented `IReactorFDSet` methods |
| `test_tcp` | ⚠️ - 318 pass · 9 fail · 40 error · 176 skip |
| `test_udp` | ⚠️ - 112 pass · 14 fail · 4 error · 72 skip |
| `test_unix` | ⚠️ - 98 pass · 4 fail · 29 error · 86 skip |
| `test_process` | ⚠️ - 94 pass · 2 fail · 15 error · 147 skip |
| `test_tls` | ⚠️ - 68 pass · 4 fail · 30 error · 47 skip |
| `test_newtls` | ⚠️ - 13 pass · 2 fail · 4 error · 8 skip |
| `test_asyncioreactor` | ⚠️ - passes, but should be skipped |
| `test_cfreactor` | ✅ - skipped |
| `test_gireactor` | ✅ - skipped |
| `test_win32events` | ✅ - skipped |

### Linting & Type Checking

Ruff & mypy are used for linting/type checking:

```bash
./lint.sh
```

## Credits

Based on Twisted's reactor interface and asyncio compatibility with contributions from the asyncio community.

See https://github.com/twisted/twisted/issues/9968 and https://github.com/twisted/twisted/issues/9967
