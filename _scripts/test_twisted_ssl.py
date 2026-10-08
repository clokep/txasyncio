"""Test SSL functionality with the AsyncioReactor.

Starts an SSL server and verifies connectSSL can connect to it.
"""

import os
import ssl
import tempfile

from twisted.internet.main import installReactor
from twisted.web.iweb import IRequest

from txasyncio.asyncioreactor import AsyncioReactor

installReactor(AsyncioReactor())  # type: ignore[no-untyped-call]

import traceback
import warnings

from OpenSSL import SSL, crypto
from twisted.internet import reactor
from twisted.internet.protocol import ClientFactory, Protocol
from twisted.web.resource import Resource
from twisted.web.server import Site


def _generate_self_signed_cert() -> tuple[str, str]:
    warnings.filterwarnings("ignore", category=DeprecationWarning)

    key = crypto.PKey()
    key.generate_key(crypto.TYPE_RSA, 2048)
    cert = crypto.X509()
    cert.get_subject().CN = "localhost"
    cert.set_serial_number(1000)
    cert.gmtime_adj_notBefore(0)
    cert.gmtime_adj_notAfter(365 * 24 * 60 * 60)
    cert.set_issuer(cert.get_subject())
    cert.set_pubkey(key)
    cert.sign(key, "sha256")

    cert_path = tempfile.mktemp(suffix=".pem")
    key_path = tempfile.mktemp(suffix=".pem")
    with open(cert_path, "wb") as f:
        f.write(crypto.dump_certificate(crypto.FILETYPE_PEM, cert))
    with open(key_path, "wb") as f:
        f.write(crypto.dump_privatekey(crypto.FILETYPE_PEM, key))
    return cert_path, key_path


class HelloResource(Resource):
    isLeaf = True

    def render_GET(self, request: IRequest) -> bytes:
        return b"Hello over SSL\n"


def main() -> None:
    cert_path, key_path = _generate_self_signed_cert()

    try:
        resource = HelloResource()  # type: ignore[no-untyped-call]
        factory = Site(resource)  # type: ignore[no-untyped-call]

        # --- Test 1: pyOpenSSL Context server ---
        warnings.filterwarnings("ignore", category=DeprecationWarning)

        pyopenssl_ctx = SSL.Context(SSL.TLS_SERVER_METHOD)
        pyopenssl_ctx.use_certificate_chain_file(cert_path)
        pyopenssl_ctx.use_privatekey_file(key_path)

        class _ContextFactory:
            def getContext(self) -> SSL.Context:
                return pyopenssl_ctx

        port = reactor.listenSSL(0, factory, _ContextFactory())  # type: ignore[attr-defined]
        addr = port.getHost()
        print(f"Test 1 PASS: pyOpenSSL Context listening on port {addr.port}")
        port.stopListening()

        # --- Test 2: connectSSL to local server ---
        server_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        server_ctx.load_cert_chain(cert_path, key_path)

        port2 = reactor.listenSSL(0, factory, server_ctx)  # type: ignore[attr-defined]
        addr2 = port2.getHost()
        print(f"  Server on port {addr2.port}")

        def _do_connectSSL() -> None:
            client_ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
            client_ctx.check_hostname = False
            client_ctx.verify_mode = ssl.CERT_NONE

            class _ClientProtocol(Protocol):
                def connectionMade(self) -> None:
                    assert self.transport is not None
                    self.transport.write(b"GET / HTTP/1.0\r\nHost: localhost\r\n\r\n")

                def dataReceived(self, data: bytes) -> None:
                    print(
                        f"Test 2 PASS: connectSSL received: {data.decode().strip()!r}"
                    )
                    assert self.transport is not None
                    self.transport.loseConnection()
                    port2.stopListening()
                    reactor.stop()

            class _ClientFactory(ClientFactory):
                protocol = _ClientProtocol

            connector = reactor.connectSSL(  # type: ignore[attr-defined]
                "127.0.0.1",
                addr2.port,
                _ClientFactory(),
                client_ctx,
            )
            print(f"  connectSSL returned {type(connector).__name__}")

        reactor.callLater(0.2, _do_connectSSL)

    except Exception:  # noqa: BLE001
        traceback.print_exc()
        reactor.stop()
    finally:
        os.unlink(cert_path)
        os.unlink(key_path)


reactor.callWhenRunning(main)
reactor.run()
