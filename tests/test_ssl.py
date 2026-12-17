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
from twisted.internet.ssl import TLSVersion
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


class _AttrContextFactory:
    """A context factory exposing certificate material as attributes."""

    def __init__(self, context: SSL.Context, **attrs: Any) -> None:
        self._context = context
        self.__dict__.update(attrs)

    def getContext(self) -> SSL.Context:
        return self._context


def _handshake_succeeds(
    server_context: ssl.SSLContext,
    alpn: list[str] | None = None,
    trust_ca: str | None = None,
) -> bool:
    """Complete a TLS handshake, optionally checking ALPN and trust."""
    loop = asyncio.new_event_loop()
    server = None
    try:
        server = loop.run_until_complete(
            asyncio.start_server(
                lambda _reader, writer: writer.close(),
                "127.0.0.1",
                0,
                ssl=server_context,
            )
        )
        port = int(server.sockets[0].getsockname()[1])
        client_context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
        client_context.check_hostname = False
        client_context.verify_mode = ssl.CERT_NONE
        if trust_ca is not None:
            client_context.load_verify_locations(cafile=trust_ca)
            client_context.verify_mode = ssl.CERT_REQUIRED
        if alpn is not None:
            client_context.set_alpn_protocols(alpn)
        _reader, writer = loop.run_until_complete(
            asyncio.open_connection(
                "127.0.0.1",
                port,
                ssl=client_context,
                server_hostname="localhost",
            )
        )
        selected = writer.get_extra_info("ssl_object").selected_alpn_protocol()
        writer.close()
        loop.run_until_complete(writer.wait_closed())
        return selected == alpn[0] if alpn is not None else True
    except ssl.SSLError:
        return False
    finally:
        if server is not None:
            server.close()
            loop.run_until_complete(server.wait_closed())
        loop.close()


class TestReactorSSL:
    @pytest.mark.filterwarnings("error::DeprecationWarning")
    def test_listenSSL_pyopenssl_context(self, reactor: AsyncioReactor) -> None:
        cert, key = _self_signed_certificate()

        ssl_ctx = SSL.Context(SSL.TLS_SERVER_METHOD)
        ssl_ctx.use_certificate(cert)  # type: ignore[arg-type]
        ssl_ctx.use_privatekey(key)  # type: ignore[arg-type]

        context_factory = _AttrContextFactory(ssl_ctx, certificate=cert, privateKey=key)

        port = reactor.listenSSL(4444, MagicMock(), context_factory)  # type: ignore[arg-type]
        port.stopListening()

    @pytest.mark.filterwarnings("error::DeprecationWarning")
    def test_listenSSL_oserror(
        self, reactor: AsyncioReactor, loop: asyncio.AbstractEventLoop
    ) -> None:
        cert, key = _self_signed_certificate()

        ssl_ctx = SSL.Context(SSL.TLS_SERVER_METHOD)
        ssl_ctx.use_certificate(cert)  # type: ignore[arg-type]
        ssl_ctx.use_privatekey(key)  # type: ignore[arg-type]

        context_factory = _AttrContextFactory(ssl_ctx, certificate=cert, privateKey=key)

        async def _raise(*args: object, **kwargs: object) -> None:
            raise OSError("Address already in use")

        loop.create_server = _raise  # type: ignore[method-assign,assignment]
        with pytest.raises(error.CannotListenError, match="Address already in use"):
            reactor.listenSSL(0, MagicMock(), context_factory)  # type: ignore[arg-type]

    def test_resolveServerSSLContext_pyopenssl_no_context(self) -> None:
        @implementer(IOpenSSLContextFactory)
        class _FakeFactory:
            def getContext(self) -> SSL.Context:
                return "not-a-real-context"  # type: ignore[return-value]

        with pytest.raises(TypeError, match="Cannot convert"):
            _resolveServerSSLContext(_FakeFactory())

    def test_resolveServerSSLContext_rejects_factory_without_material(self) -> None:
        """Unknown factories cannot be converted without cert/key attributes."""
        factory = SimpleNamespace(getContext=lambda: SSL.Context(SSL.TLS_SERVER_METHOD))

        with pytest.raises(TypeError, match="certificateFileName"):
            _resolveServerSSLContext(factory)  # type: ignore[arg-type]

    def test_resolveServerSSLContext_loads_cert_from_filename_factory(
        self, tmp_path: Any
    ) -> None:
        """The pyOpenSSL context need not contain the cert when files are exposed."""
        cert, key = _self_signed_certificate()
        cert_path = tmp_path / "server.crt"
        key_path = tmp_path / "server.key"
        cert_path.write_bytes(cert.public_bytes(serialization.Encoding.PEM))
        key_path.write_bytes(
            key.private_bytes(
                serialization.Encoding.PEM,
                serialization.PrivateFormat.TraditionalOpenSSL,
                serialization.NoEncryption(),
            )
        )
        factory = _AttrContextFactory(
            SSL.Context(SSL.TLS_SERVER_METHOD),
            certificateFileName=str(cert_path),
            privateKeyFileName=str(key_path),
        )

        stdlib_ctx = _resolveServerSSLContext(factory)  # type: ignore[arg-type]

        assert _handshake_succeeds(stdlib_ctx)

    def test_resolveServerSSLContext_includes_extra_chain_from_filename_factory(
        self, tmp_path: Any
    ) -> None:
        """Intermediates from a filename factory must be sent to the peer."""
        certs = _generate_chain_certificates(str(tmp_path))
        with open(certs["intermediate"], "rb") as f:
            intermediate = x509.load_pem_x509_certificate(f.read())
        factory = _AttrContextFactory(
            SSL.Context(SSL.TLS_SERVER_METHOD),
            certificateFileName=certs["server"],
            privateKeyFileName=certs["server_key"],
            extraCertChain=[intermediate],
        )

        stdlib_ctx = _resolveServerSSLContext(factory)  # type: ignore[arg-type]

        assert _handshake_succeeds(stdlib_ctx, trust_ca=certs["root"])

    def test_resolveServerSSLContext_loads_cert_key_attributes(self) -> None:
        """Factories exposing cert/key objects work without CFFI extraction."""
        cert, key = _self_signed_certificate()
        factory = _AttrContextFactory(
            SSL.Context(SSL.TLS_SERVER_METHOD), certificate=cert, privateKey=key
        )

        stdlib_ctx = _resolveServerSSLContext(factory)  # type: ignore[arg-type]

        assert _handshake_succeeds(stdlib_ctx)

    def test_resolveServerSSLContext_copies_ca_certs_and_verify_mode(
        self, tmp_path: Any
    ) -> None:
        """CA certs and verification survive the conversion."""
        cert, key = _self_signed_certificate()
        certs = _generate_certificates(str(tmp_path))
        with open(certs["ca"], "rb") as f:
            ca_cert = x509.load_pem_x509_certificate(f.read())
        factory = _AttrContextFactory(
            SSL.Context(SSL.TLS_SERVER_METHOD),
            certificate=cert,
            privateKey=key,
            verify=True,
            caCerts=[ca_cert],
        )

        stdlib_ctx = _resolveServerSSLContext(factory)  # type: ignore[arg-type]

        assert stdlib_ctx.verify_mode == ssl.CERT_REQUIRED
        assert "test CA" in _common_names(stdlib_ctx.get_ca_certs())

    def test_resolveServerSSLContext_copies_ciphers_and_version_bounds(self) -> None:
        """Cipher and TLS version settings survive the conversion."""
        cert, key = _self_signed_certificate()
        factory = _AttrContextFactory(
            SSL.Context(SSL.TLS_SERVER_METHOD),
            certificate=cert,
            privateKey=key,
            acceptableCiphers="AES128-SHA:AES256-SHA",
            raiseMinimumTo=TLSVersion.TLSv1_2,
            lowerMaximumSecurityTo=TLSVersion.TLSv1_2,
        )

        stdlib_ctx = _resolveServerSSLContext(factory)  # type: ignore[arg-type]

        assert stdlib_ctx.minimum_version == ssl.TLSVersion.TLSv1_2
        assert stdlib_ctx.maximum_version == ssl.TLSVersion.TLSv1_2
        names = {cipher["name"] for cipher in stdlib_ctx.get_ciphers()}
        assert "AES128-SHA" in names
        assert "ECDHE-RSA-AES256-GCM-SHA384" not in names

    def test_resolveServerSSLContext_copies_alpn_protocols(self) -> None:
        """ALPN protocols from the factory are offered during handshake."""
        cert, key = _self_signed_certificate()
        factory = _AttrContextFactory(
            SSL.Context(SSL.TLS_SERVER_METHOD),
            certificate=cert,
            privateKey=key,
            _acceptableProtocols=[b"h2", b"http/1.1"],
        )

        stdlib_ctx = _resolveServerSSLContext(factory)  # type: ignore[arg-type]

        assert _handshake_succeeds(stdlib_ctx, alpn=["h2"])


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


def _generate_chain_certificates(directory: str) -> dict[str, str]:
    """Write a root CA, an intermediate CA, and a server cert signed by it."""
    now = datetime.datetime.now(datetime.UTC)
    root_key = ec.generate_private_key(ec.SECP256R1())
    root_name = x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "test root")])
    root_cert = (
        x509.CertificateBuilder()
        .subject_name(root_name)
        .issuer_name(root_name)
        .public_key(root_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(hours=1))
        .not_valid_after(now + datetime.timedelta(hours=1))
        .add_extension(x509.BasicConstraints(ca=True, path_length=None), critical=True)
        .sign(root_key, hashes.SHA256())
    )
    intermediate_key = ec.generate_private_key(ec.SECP256R1())
    intermediate_name = x509.Name(
        [x509.NameAttribute(NameOID.COMMON_NAME, "test intermediate")]
    )
    intermediate_cert = (
        x509.CertificateBuilder()
        .subject_name(intermediate_name)
        .issuer_name(root_name)
        .public_key(intermediate_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(hours=1))
        .not_valid_after(now + datetime.timedelta(hours=1))
        .add_extension(x509.BasicConstraints(ca=True, path_length=0), critical=True)
        .sign(root_key, hashes.SHA256())
    )
    server_key = ec.generate_private_key(ec.SECP256R1())
    server_cert = (
        x509.CertificateBuilder()
        .subject_name(x509.Name([x509.NameAttribute(NameOID.COMMON_NAME, "localhost")]))
        .issuer_name(intermediate_name)
        .public_key(server_key.public_key())
        .serial_number(x509.random_serial_number())
        .not_valid_before(now - datetime.timedelta(hours=1))
        .not_valid_after(now + datetime.timedelta(hours=1))
        .add_extension(
            x509.SubjectAlternativeName([x509.DNSName("localhost")]), critical=False
        )
        .sign(intermediate_key, hashes.SHA256())
    )

    paths: dict[str, str] = {}
    for name, cert in (
        ("root", root_cert),
        ("intermediate", intermediate_cert),
        ("server", server_cert),
    ):
        paths[name] = os.path.join(directory, f"{name}.crt")
        with open(paths[name], "wb") as f:
            f.write(cert.public_bytes(serialization.Encoding.PEM))
    paths["server_key"] = os.path.join(directory, "server.key")
    with open(paths["server_key"], "wb") as f:
        f.write(
            server_key.private_bytes(
                serialization.Encoding.PEM,
                serialization.PrivateFormat.TraditionalOpenSSL,
                serialization.NoEncryption(),
            )
        )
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


class _PyOpenSSLContextFactory:
    """Stands in for a context factory that hands back a pyOpenSSL context."""

    def __init__(self, context: SSL.Context) -> None:
        self._context = context

    def getContext(self) -> SSL.Context:
        return self._context


class _TestClientContextFactory:
    """Test-only pyOpenSSL context factory built from a config stub."""

    def __init__(self, cfg: Any) -> None:
        self._cfg = cfg
        self.getContext()

    def getContext(self) -> SSL.Context:
        ctx = SSL.Context(SSL.SSLv23_METHOD)
        if self._cfg.redis_ca_file or getattr(self._cfg, "redis_verify", False):
            ctx.set_verify(
                SSL.VERIFY_PEER | SSL.VERIFY_FAIL_IF_NO_PEER_CERT,
                lambda *args: True,
            )
        if self._cfg.redis_ca_file:
            with open(self._cfg.redis_ca_file, "rb") as f:
                self.caCerts = [x509.load_pem_x509_certificate(f.read())]
        if self._cfg.redis_certificate and self._cfg.redis_private_key:
            with open(self._cfg.redis_certificate, "rb") as f:
                self.certificate = x509.load_pem_x509_certificate(f.read())
            with open(self._cfg.redis_private_key, "rb") as f:
                self.privateKey = serialization.load_pem_private_key(
                    f.read(), password=None
                )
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

    def _factory(self, config: dict[str, str | bool | None]) -> Any:
        """Build a pyOpenSSL factory from a stub config.

        A stub config stands in for a real config so this tests the TLS
        translation rather than the config plumbing.
        """
        return _TestClientContextFactory(
            cast(
                "Any",
                SimpleNamespace(
                    redis_use_tls=config.get("use_tls", False),
                    redis_certificate=config.get("certificate_file"),
                    redis_private_key=config.get("private_key_file"),
                    redis_ca_file=config.get("ca_file"),
                    redis_ca_path=config.get("ca_path"),
                    redis_verify=config.get("verify", False),
                ),
            )
        )

    def _resolve(self, config: dict[str, str | bool | None]) -> ssl.SSLContext:
        """Build the context the reactor would use for the given config."""
        return _resolveClientSSLContext(self._factory(config))

    def test_verifies_the_server_by_default(self, tmp_path: Any) -> None:
        """A TLS context must not silently skip certificate verification."""
        certs = _generate_certificates(str(tmp_path))
        context = self._resolve({"use_tls": True, "ca_file": certs["ca"]})

        assert context.verify_mode == ssl.CERT_REQUIRED
        # pyOpenSSL factories don't configure hostname checking.
        assert not context.check_hostname

    def test_ca_certificate_is_in_the_trust_store(self, tmp_path: Any) -> None:
        """The configured CA has to reach the context the socket is opened with."""
        certs = _generate_certificates(str(tmp_path))
        context = self._resolve({"use_tls": True, "ca_file": certs["ca"]})

        assert "test CA" in _common_names(context.get_ca_certs())

    def test_verifying_factory_without_ca_is_rejected(self) -> None:
        """Verification without an exposed CA must not be silently dropped."""
        with pytest.raises(TypeError, match="CA certificates"):
            self._resolve({"use_tls": True, "verify": True})

    def test_trusted_server_is_accepted(self, tmp_path: Any) -> None:
        """The same connection succeeds once the CA is configured."""
        certs = _generate_certificates(str(tmp_path))
        factory = self._factory({"use_tls": True, "ca_file": certs["ca"]})
        port = self._serve_tls(require_client_cert=False, certs=certs)

        client = self._connect(factory, port)

        assert client.connected, f"handshake failed: {client.lost}"

    def test_connectSSL_gives_protocol_an_ssl_transport(self, tmp_path: Any) -> None:
        """An outgoing TLS connection must expose ISSLTransport to Twisted."""
        certs = _generate_certificates(str(tmp_path))
        factory = self._factory({"use_tls": True, "ca_file": certs["ca"]})
        port = self._serve_tls(require_client_cert=False, certs=certs)

        client = self._connect(factory, port)

        assert client.connected, f"handshake failed: {client.lost}"
        assert ISSLTransport.providedBy(client.transport)

    def test_client_certificate_is_presented(self, tmp_path: Any) -> None:
        """A server that requires a client certificate must be satisfied.

        Without the configured certificate the handshake never completes, so
        this only passes if the certificate survives the handover.
        """
        certs = _generate_certificates(str(tmp_path))
        factory = self._factory(
            {
                "use_tls": True,
                "ca_file": certs["ca"],
                "certificate_file": certs["client"],
                "private_key_file": certs["client_key"],
            }
        )
        port = self._serve_tls(require_client_cert=True, certs=certs)

        client = self._connect(factory, port)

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

        assert "CA" in str(cm.value)

    def test_pyopenssl_context_without_verification_is_accepted(self) -> None:
        """There is nothing to lose when the caller turned verification off."""
        pyopenssl_context = SSL.Context(SSL.SSLv23_METHOD)
        pyopenssl_context.set_verify(SSL.VERIFY_NONE, lambda *args: True)

        context = _resolveClientSSLContext(_PyOpenSSLContextFactory(pyopenssl_context))  # type: ignore[arg-type]

        assert context.verify_mode == ssl.CERT_NONE
        assert not context.check_hostname

    def _connect(self, contextFactory: Any, port: int) -> _RecordingProtocol:
        """Connect over TLS and give the handshake time to finish."""
        factory = _RecordingFactory()
        self.reactor.connectSSL(
            "localhost",
            port,
            factory,
            contextFactory,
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
