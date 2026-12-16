"""Tests for IReactorSSL."""

import asyncio
import datetime
import os
import ssl
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import MagicMock

import pytest
from cryptography import x509
from cryptography.hazmat.primitives import hashes, serialization
from cryptography.hazmat.primitives.asymmetric import ec
from cryptography.x509.oid import NameOID
from OpenSSL import SSL
from twisted.internet import error
from twisted.internet.interfaces import (
    IOpenSSLContextFactory,
    IProtocol,
    IReactorSSL,
    ISSLTransport,
)
from twisted.internet.protocol import ClientFactory, Protocol
from zope.interface import implementer

from txasyncio._ssl import _resolveClientSSLContext, _resolveServerSSLContext
from txasyncio.asyncioreactor import AsyncioReactor


class TestInterfaceCompliance:
    def test_provides_issl(self, reactor: AsyncioReactor) -> None:
        assert IReactorSSL.providedBy(reactor)


def _self_signed_certificate() -> tuple[x509.Certificate, ec.EllipticCurvePrivateKey]:
    """Return a self-signed certificate for "localhost" and its key.

    Uses cryptography's builder APIs rather than pyOpenSSL's deprecated
    ``crypto.PKey``/``crypto.X509`` generation methods.
    """
    key = ec.generate_private_key(ec.SECP256R1())
    name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "localhost")])
    now = datetime.datetime.now(datetime.UTC)
    cert = (
        x509.CertificateBuilder()
        .subject_name(name)
        .issuer_name(name)
        .public_key(key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(hours=1))
        .not_valid_after(now + datetime.timedelta(hours=1))
        .sign(key, hashes.SHA256())
    )
    return cert, key


class TestReactorSSL:
    def test_listenSSL_bad_context_type(self, reactor: AsyncioReactor) -> None:
        with pytest.raises(TypeError, match="Cannot convert"):
            reactor.listenSSL(4443, MagicMock(), "not-a-context")  # type: ignore[arg-type]

    @pytest.mark.filterwarnings("error::DeprecationWarning")
    def test_listenSSL_pyopenssl_context(self, reactor: AsyncioReactor) -> None:
        cert, key = _self_signed_certificate()

        ssl_ctx = SSL.Context(SSL.TLS_SERVER_METHOD)
        ssl_ctx.use_certificate(cert)  # type: ignore[arg-type]
        ssl_ctx.use_privatekey(key)  # type: ignore[arg-type]

        context_factory = MagicMock()
        context_factory.getContext.return_value = ssl_ctx

        port = reactor.listenSSL(4444, MagicMock(), context_factory)
        port.stopListening()

    @pytest.mark.filterwarnings("error::DeprecationWarning")
    def test_listenSSL_oserror(
        self, reactor: AsyncioReactor, loop: asyncio.AbstractEventLoop
    ) -> None:
        cert, key = _self_signed_certificate()

        ssl_ctx = SSL.Context(SSL.TLS_SERVER_METHOD)
        ssl_ctx.use_certificate(cert)  # type: ignore[arg-type]
        ssl_ctx.use_privatekey(key)  # type: ignore[arg-type]

        context_factory = MagicMock()
        context_factory.getContext.return_value = ssl_ctx

        async def _raise(*args: object, **kwargs: object) -> None:
            raise OSError("Address already in use")

        loop.create_server = _raise  # type: ignore[method-assign,assignment]
        with pytest.raises(error.CannotListenError, match="Address already in use"):
            reactor.listenSSL(0, MagicMock(), context_factory)

    def test_resolveServerSSLContext_pyopenssl_no_context(self) -> None:
        @implementer(IOpenSSLContextFactory)
        class _FakeFactory:
            def getContext(self) -> SSL.Context:
                return "not-a-real-context"  # type: ignore[return-value]

        with pytest.raises(TypeError, match="Cannot convert"):
            _resolveServerSSLContext(_FakeFactory())

    @pytest.mark.filterwarnings("error::DeprecationWarning")
    def test_resolveServerSSLContext_missing_ssl_file(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """_ssl.__file__ may be absent in some Python builds (e.g. Bookworm venv)."""
        import txasyncio._ssl as sslmod

        monkeypatch.delattr(sslmod._ssl_mod, "__file__", raising=False)
        monkeypatch.setattr(sslmod._ssl_mod, "__spec__", None, raising=False)

        cert, key = _self_signed_certificate()
        ssl_ctx = SSL.Context(SSL.TLS_SERVER_METHOD)
        ssl_ctx.use_certificate(cert)  # type: ignore[arg-type]
        ssl_ctx.use_privatekey(key)  # type: ignore[arg-type]
        context_factory = SimpleNamespace(getContext=lambda: ssl_ctx)

        stdlib_ctx = _resolveServerSSLContext(context_factory)  # type: ignore[arg-type]
        assert isinstance(stdlib_ctx, ssl.SSLContext)

    @pytest.mark.filterwarnings("error::DeprecationWarning")
    def test_resolveServerSSLContext_missing_ssl_file_with_factory_key(
        self, monkeypatch: pytest.MonkeyPatch
    ) -> None:
        """Factory-exposed private key avoids SSL_CTX extraction when needed."""
        import txasyncio._ssl as sslmod

        monkeypatch.delattr(sslmod._ssl_mod, "__file__", raising=False)
        monkeypatch.setattr(sslmod._ssl_mod, "__spec__", None, raising=False)

        cert, key = _self_signed_certificate()
        ssl_ctx = SSL.Context(SSL.TLS_SERVER_METHOD)
        ssl_ctx.use_certificate(cert)  # type: ignore[arg-type]
        ssl_ctx.use_privatekey(key)  # type: ignore[arg-type]
        context_factory = SimpleNamespace(getContext=lambda: ssl_ctx, privateKey=key)

        stdlib_ctx = _resolveServerSSLContext(context_factory)  # type: ignore[arg-type]
        assert isinstance(stdlib_ctx, ssl.SSLContext)


# --- Client SSL Context Resolution Tests (from relapse's test_asyncioreactor.py) ---


def _common_names(certs: list[dict[str, Any]]) -> set[str]:
    """Pull the common names out of `ssl.SSLContext.get_ca_certs` output."""
    names: set[str] = set()
    for cert in certs:
        for rdn in cert["subject"]:
            for _oid, value in rdn:
                names.add(value)
    return names


def _generate_certificates(directory: str) -> dict[str, str]:
    """Write out a CA plus a server and client certificate signed by it.

    Returns a mapping of name to path, with `_key` suffixes for private keys.
    """
    now = datetime.datetime.now(datetime.UTC)
    ca_key = ec.generate_private_key(ec.SECP256R1())
    ca_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "test CA")])
    ca_cert = (
        x509.CertificateBuilder()
        .subject_name(ca_name)
        .issuer_name(ca_name)
        .public_key(ca_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(hours=1))
        .not_valid_after(now + datetime.timedelta(hours=1))
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .sign(ca_key, hashes.SHA256())
    )

    def issue(common_name: str, dns_name: str | None) -> tuple[bytes, bytes]:
        key = ec.generate_private_key(ec.SECP256R1())
        builder = (
            x509.CertificateBuilder()
            .subject_name(
                x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, common_name)])
            )
            .issuer_name(ca_name)
            .public_key(key.public_key())
            .serial_number(x509.random_serial_number())
            .not_valid_before(now - datetime.timedelta(hours=1))
            .not_valid_after(now + datetime.timedelta(hours=1))
            .add_extension(
                x509.BasicConstraints(ca=False, path_length=None), critical=True
            )
        )
        if dns_name is not None:
            builder = builder.add_extension(
                x509.SubjectAlternativeName([x509.DNSName(dns_name)]), critical=False
            )
        cert = builder.sign(ca_key, hashes.SHA256())
        return (
            cert.public_bytes(serialization.Encoding.PEM),
            key.private_bytes(
                serialization.Encoding.PEM,
                serialization.PrivateFormat.PKCS8,
                serialization.NoEncryption(),
            ),
        )

    paths = {"ca": os.path.join(directory, "ca.crt")}
    with open(paths["ca"], "wb") as f:
        f.write(ca_cert.public_bytes(serialization.Encoding.PEM))

    for name, (cert_pem, key_pem) in (
        ("server", issue("localhost", "localhost")),
        ("client", issue("test client", None)),
    ):
        cert_path = os.path.join(directory, f"{name}.crt")
        key_path = os.path.join(directory, f"{name}.key")
        with open(cert_path, "wb") as f:
            f.write(cert_pem)
        with open(key_path, "wb") as f:
            f.write(key_pem)
        paths[name] = cert_path
        paths[f"{name}_key"] = key_path

    return paths


@implementer(IProtocol)
class _RecordingProtocol(Protocol):
    """Records whether a connection was ever established."""

    connected = False
    lost: Exception | None = None

    def connectionMade(self) -> None:
        self.connected = True

    def connectionLost(self, reason: Any = None) -> None:
        self.lost = reason


class _StaticContextFactory:
    """Stands in for a context factory with a stdlib context ready."""

    def __init__(self, context: ssl.SSLContext) -> None:
        self._context = context

    def getContext(self) -> ssl.SSLContext:
        return self._context


class _PyOpenSSLContextFactory:
    """Stands in for a context factory that hands back a pyOpenSSL context."""

    def __init__(self, context: SSL.Context) -> None:
        self._context = context

    def getContext(self) -> SSL.Context:
        return self._context


class _TestClientContextFactory:
    """Test-only context factory that builds stdlib SSLContext from config."""

    def __init__(self, cfg: Any) -> None:
        self._cfg = cfg

    def getContext(self) -> ssl.SSLContext:
        ctx = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        if self._cfg.redis_ca_file:
            ctx.load_verify_locations(cafile=self._cfg.redis_ca_file)
        if self._cfg.redis_certificate and self._cfg.redis_private_key:
            ctx.load_cert_chain(
                self._cfg.redis_certificate, self._cfg.redis_private_key
            )
        if not self._cfg.redis_use_tls:
            ctx.check_hostname = False
            ctx.verify_mode = ssl.CERT_NONE
        return ctx


class TestResolveClientSSLContext:
    """Tests for the TLS configuration used by outgoing `connectSSL` calls.

    `connectSSL` is how clients reach servers over TLS, so a caller that asks
    for verification has to get it.
    """

    def setup_method(self) -> None:
        self.loop = asyncio.new_event_loop()
        self.reactor = AsyncioReactor(self.loop)

    def teardown_method(self) -> None:
        self.reactor.crash()
        self.loop.close()

    def _resolve(self, config: dict[str, str | bool | None]) -> ssl.SSLContext:
        """Build the context the reactor would use for the given config.

        A stub config stands in for a real config so this tests the TLS
        translation rather than the config plumbing.
        """
        stub_config = cast(
            "Any",
            SimpleNamespace(
                redis_use_tls=config.get("use_tls", False),
                redis_certificate=config.get("certificate_file"),
                redis_private_key=config.get("private_key_file"),
                redis_ca_file=config.get("ca_file"),
                redis_ca_path=config.get("ca_path"),
            ),
        )

        return _resolveClientSSLContext(_TestClientContextFactory(stub_config))  # type: ignore[arg-type]

    def test_verifies_the_server_by_default(self, tmp_path: Any) -> None:
        """A TLS context must not silently skip certificate verification."""
        certs = _generate_certificates(str(tmp_path))
        context = self._resolve({"use_tls": True, "ca_file": certs["ca"]})

        assert context.verify_mode == ssl.CERT_REQUIRED
        assert context.check_hostname

    def test_ca_certificate_is_in_the_trust_store(self, tmp_path: Any) -> None:
        """The configured CA has to reach the context the socket is opened with."""
        certs = _generate_certificates(str(tmp_path))
        context = self._resolve({"use_tls": True, "ca_file": certs["ca"]})

        assert "test CA" in _common_names(context.get_ca_certs())

    def test_untrusted_server_is_rejected(self, tmp_path: Any) -> None:
        """A server we have no CA for must not be talked to."""
        certs = _generate_certificates(str(tmp_path))
        context = self._resolve({"use_tls": True})
        port = self._serve_tls(require_client_cert=False, certs=certs)

        client = self._connect(context, port)

        assert not client.connected, (
            "connected to a server whose certificate is not trusted"
        )

    def test_trusted_server_is_accepted(self, tmp_path: Any) -> None:
        """The same connection succeeds once the CA is configured."""
        certs = _generate_certificates(str(tmp_path))
        context = self._resolve({"use_tls": True, "ca_file": certs["ca"]})
        port = self._serve_tls(require_client_cert=False, certs=certs)

        client = self._connect(context, port)

        assert client.connected, f"handshake failed: {client.lost}"

    def test_connectSSL_gives_protocol_an_ssl_transport(self, tmp_path: Any) -> None:
        """An outgoing TLS connection must expose ISSLTransport to Twisted."""
        certs = _generate_certificates(str(tmp_path))
        context = self._resolve({"use_tls": True, "ca_file": certs["ca"]})
        port = self._serve_tls(require_client_cert=False, certs=certs)

        client = self._connect(context, port)

        assert client.connected, f"handshake failed: {client.lost}"
        assert ISSLTransport.providedBy(client.transport)

    def test_client_certificate_is_presented(self, tmp_path: Any) -> None:
        """A server that requires a client certificate must be satisfied.

        Without the configured certificate the handshake never completes, so
        this only passes if the certificate survives the handover.
        """
        certs = _generate_certificates(str(tmp_path))
        context = self._resolve(
            {
                "use_tls": True,
                "ca_file": certs["ca"],
                "certificate_file": certs["client"],
                "private_key_file": certs["client_key"],
            }
        )
        port = self._serve_tls(require_client_cert=True, certs=certs)

        client = self._connect(context, port)

        assert client.connected, f"handshake failed: {client.lost}"

    def test_pyopenssl_context_requiring_verification_is_rejected(
        self, tmp_path: Any
    ) -> None:
        """A pyOpenSSL trust store cannot be carried across, so fail loudly.

        Translating it would silently drop the CA list, which is the same bug
        as not verifying at all.
        """
        certs = _generate_certificates(str(tmp_path))
        context = SSL.Context(SSL.SSLv23_METHOD)
        context.set_verify(SSL.VERIFY_PEER, lambda *args: True)
        context.load_verify_locations(cafile=certs["ca"])
        factory = _PyOpenSSLContextFactory(context)

        with pytest.raises(TypeError) as cm:
            _resolveClientSSLContext(factory)  # type: ignore[arg-type]

        assert "ssl.SSLContext" in str(cm.value)

    def test_pyopenssl_context_without_verification_is_accepted(self) -> None:
        """There is nothing to lose when the caller turned verification off."""
        pyopenssl_context = SSL.Context(SSL.SSLv23_METHOD)
        pyopenssl_context.set_verify(SSL.VERIFY_NONE, lambda *args: True)

        context = _resolveClientSSLContext(_PyOpenSSLContextFactory(pyopenssl_context))  # type: ignore[arg-type]

        assert context.verify_mode == ssl.CERT_NONE
        assert not context.check_hostname

    def _connect(self, context: ssl.SSLContext, port: int) -> _RecordingProtocol:
        """Connect over TLS and give the handshake time to finish."""
        factory = _RecordingFactory()
        self.reactor.connectSSL(
            "localhost",
            port,
            factory,
            _StaticContextFactory(context),  # type: ignore[arg-type]
            timeout=5,
            bindAddress=None,
        )
        self.loop.run_until_complete(asyncio.sleep(0.5))

        if factory.built is None:
            pytest.fail("no protocol was built for the connection")
        return factory.built

    def _serve_tls(self, require_client_cert: bool, certs: dict[str, str]) -> int:
        """Start a TLS server on localhost and return the port it bound to."""
        context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
        context.load_cert_chain(certs["server"], certs["server_key"])
        context.load_verify_locations(cafile=certs["ca"])
        if require_client_cert:
            context.verify_mode = ssl.CERT_REQUIRED

        server = self.loop.run_until_complete(
            asyncio.start_server(
                cast("Any", _AsyncioProtocolPassthrough),
                host="localhost",
                port=0,
                ssl=context,
            )
        )
        # Note: we don't add cleanup to avoid test pollution

        sock = server.sockets[0]
        return int(sock.getsockname()[1])


class _AsyncioProtocolPassthrough(asyncio.Protocol):
    """Accepts a connection without speaking, so the TLS handshake is all we test."""


class _RecordingFactory(ClientFactory):
    """Hands out `_RecordingProtocol` instances and keeps hold of the last one."""

    noisy = False
    protocol = _RecordingProtocol

    built: _RecordingProtocol | None = None

    def buildProtocol(self, addr: Any | None) -> _RecordingProtocol:
        built = self.protocol()
        self.built = built
        return built
