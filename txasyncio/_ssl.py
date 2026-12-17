"""
SSL context resolution
"""

import os
import ssl as _ssl_stdlib
import tempfile
from collections.abc import Iterator
from contextlib import contextmanager
from typing import Any

from cryptography import x509 as _crypto_x509
from cryptography.hazmat.primitives import serialization
from OpenSSL import SSL as _pyopenssl_ssl, crypto as _pyopenssl_crypto
from twisted.internet.interfaces import IOpenSSLContextFactory


def _certificate_pem(certificate: Any) -> bytes:
    """Serialize a cryptography or pyOpenSSL certificate to PEM."""
    if isinstance(certificate, _pyopenssl_crypto.X509):
        return _pyopenssl_crypto.dump_certificate(
            _pyopenssl_crypto.FILETYPE_PEM, certificate
        )
    if isinstance(certificate, _crypto_x509.Certificate):
        return certificate.public_bytes(serialization.Encoding.PEM)
    raise TypeError(f"Unsupported certificate type: {type(certificate).__name__}")


def _private_key_pem(private_key: Any) -> bytes:
    """Serialize a cryptography or pyOpenSSL private key to PEM."""
    key = private_key
    if isinstance(key, _pyopenssl_crypto.PKey):
        key = key.to_cryptography_key()
    try:
        pem: bytes = key.private_bytes(
            serialization.Encoding.PEM,
            serialization.PrivateFormat.TraditionalOpenSSL,
            serialization.NoEncryption(),
        )
        return pem
    except (AttributeError, TypeError, ValueError) as exc:
        raise TypeError(
            f"Unsupported private key type: {type(private_key).__name__}"
        ) from exc


@contextmanager
def _certificate_files(
    contextFactory: IOpenSSLContextFactory, required: bool
) -> Iterator[tuple[Any, Any]]:
    """Yield ``(certfile, keyfile)`` usable by ``load_cert_chain``.

    Factories that expose file names are used directly; factories that expose
    certificate/key objects get temporary PEM files. Client factories may
    expose neither, in which case ``(None, None)`` is yielded.
    """
    extra_certs = getattr(contextFactory, "extraCertChain", None) or ()
    cert_file = getattr(contextFactory, "certificateFileName", None)
    key_file = getattr(contextFactory, "privateKeyFileName", None)
    if cert_file is not None and key_file is not None:
        if not extra_certs:
            yield cert_file, key_file
            return
        with open(os.fspath(cert_file), "rb") as f:
            cert_pem = f.read()
        cert_pem += b"".join(_certificate_pem(cert) for cert in extra_certs)
        with tempfile.TemporaryDirectory() as directory:
            chained_cert = os.path.join(directory, "cert.pem")
            with open(chained_cert, "wb") as f:
                f.write(cert_pem)
            yield chained_cert, key_file
        return

    certificate = getattr(contextFactory, "certificate", None)
    private_key = getattr(contextFactory, "privateKey", None)
    if certificate is None or private_key is None:
        if required:
            raise TypeError(
                f"Cannot convert {type(contextFactory).__name__} context factory: "
                "expose certificateFileName/privateKeyFileName or "
                "certificate/privateKey attributes"
            )
        yield None, None
        return

    cert_pem = _certificate_pem(certificate)
    for extra in extra_certs:
        cert_pem += _certificate_pem(extra)
    key_pem = _private_key_pem(private_key)

    with tempfile.TemporaryDirectory() as directory:
        cert_file = os.path.join(directory, "cert.pem")
        key_file = os.path.join(directory, "key.pem")
        with open(cert_file, "wb") as f:
            f.write(cert_pem)
        with open(key_file, "wb") as f:
            f.write(key_pem)
        yield cert_file, key_file


def _tls_version(value: Any) -> _ssl_stdlib.TLSVersion | None:
    """Map a Twisted TLSVersion constant onto the stdlib equivalent."""
    name = getattr(value, "name", None)
    if name == "TLSv1_0":
        name = "TLSv1"
    if isinstance(name, str):
        return getattr(_ssl_stdlib.TLSVersion, name, None)
    return None


def _apply_verification(
    ctx: _ssl_stdlib.SSLContext,
    contextFactory: IOpenSSLContextFactory,
    pyopenssl_ctx: _pyopenssl_ssl.Context,
) -> None:
    """Copy CA certs and verification mode from the factory, where possible."""
    ca_certs = getattr(contextFactory, "caCerts", None)
    if ca_certs:
        cadata = b"".join(_certificate_pem(cert) for cert in ca_certs).decode("ascii")
        ctx.load_verify_locations(cadata=cadata)

    verify = getattr(contextFactory, "verify", None)
    if verify is True:
        require = getattr(contextFactory, "requireCertificate", True)
        ctx.verify_mode = (
            _ssl_stdlib.CERT_REQUIRED if require else _ssl_stdlib.CERT_OPTIONAL
        )
    elif verify is False:
        ctx.verify_mode = _ssl_stdlib.CERT_NONE
    elif pyopenssl_ctx.get_verify_mode() & _pyopenssl_ssl.VERIFY_PEER:
        mode = pyopenssl_ctx.get_verify_mode()
        ctx.verify_mode = (
            _ssl_stdlib.CERT_REQUIRED
            if mode & _pyopenssl_ssl.VERIFY_FAIL_IF_NO_PEER_CERT
            else _ssl_stdlib.CERT_OPTIONAL
        )
    else:
        ctx.verify_mode = _ssl_stdlib.CERT_NONE

    if ctx.verify_mode != _ssl_stdlib.CERT_NONE and not ca_certs:
        raise TypeError(
            "Cannot convert a context factory that verifies the peer without "
            "exposing its CA certificates. Expose them as caCerts."
        )


def _apply_ciphers(
    ctx: _ssl_stdlib.SSLContext, contextFactory: IOpenSSLContextFactory
) -> None:
    """Copy an explicit cipher configuration into *ctx*, if representable."""
    ciphers = getattr(contextFactory, "acceptableCiphers", None)
    if ciphers is None:
        return
    if isinstance(ciphers, str):
        cipher_string = ciphers
    else:
        selected = getattr(ciphers, "_ciphers", None)
        if selected is None:
            return
        # TLS 1.3 ciphersuites cannot be set via SSLContext.set_ciphers.
        cipher_string = ":".join(
            cipher.fullName
            for cipher in selected
            if not cipher.fullName.startswith("TLS_")
        )
    try:
        ctx.set_ciphers(cipher_string)
    except (_ssl_stdlib.SSLError, ValueError):
        pass  # Best effort: an unusable cipher list is not a conversion failure.


def _apply_parameters(
    ctx: _ssl_stdlib.SSLContext,
    contextFactory: IOpenSSLContextFactory,
    pyopenssl_ctx: _pyopenssl_ssl.Context,
) -> None:
    """Copy the settings that stdlib ``SSLContext`` can represent."""
    _apply_verification(ctx, contextFactory, pyopenssl_ctx)
    _apply_ciphers(ctx, contextFactory)

    for attr in ("raiseMinimumTo", "insecurelyLowerMinimumTo"):
        version = _tls_version(getattr(contextFactory, attr, None))
        if version is not None:
            ctx.minimum_version = version
    maximum = _tls_version(getattr(contextFactory, "lowerMaximumSecurityTo", None))
    if maximum is not None:
        ctx.maximum_version = maximum

    method = getattr(contextFactory, "method", None)
    if method is None:
        method = getattr(contextFactory, "sslmethod", None)
    for pyopenssl_method, version in (
        (_pyopenssl_ssl.TLSv1_2_METHOD, _ssl_stdlib.TLSVersion.TLSv1_2),
        (_pyopenssl_ssl.TLSv1_1_METHOD, _ssl_stdlib.TLSVersion.TLSv1_1),
        (_pyopenssl_ssl.TLSv1_METHOD, _ssl_stdlib.TLSVersion.TLSv1),
    ):
        if method == pyopenssl_method:
            ctx.minimum_version = version
            ctx.maximum_version = version
            break

    protocols = getattr(contextFactory, "_acceptableProtocols", None)
    if protocols is None:
        protocols = getattr(contextFactory, "acceptableProtocols", None)
    if protocols:
        try:
            ctx.set_alpn_protocols(
                [
                    p.decode("ascii") if isinstance(p, bytes) else str(p)
                    for p in protocols
                ]
            )
        except (_ssl_stdlib.SSLError, ValueError, TypeError):
            pass

    dh_file = getattr(getattr(contextFactory, "dhParameters", None), "_dhFile", None)
    dh_path = getattr(dh_file, "path", None)
    if dh_path is not None and hasattr(ctx, "load_dh_params"):
        try:
            ctx.load_dh_params(os.fspath(dh_path))
        except (OSError, ValueError, _ssl_stdlib.SSLError):
            pass


def _resolveServerSSLContext(
    contextFactory: IOpenSSLContextFactory,
) -> _ssl_stdlib.SSLContext:
    """Resolve a server-side SSL context for use with asyncio."""
    pyopenssl_ctx = contextFactory.getContext()
    with _certificate_files(contextFactory, required=True) as (cert_file, key_file):
        stdlib_ctx = _ssl_stdlib.SSLContext(_ssl_stdlib.PROTOCOL_TLS_SERVER)
        stdlib_ctx.load_cert_chain(certfile=cert_file, keyfile=key_file)
    _apply_parameters(stdlib_ctx, contextFactory, pyopenssl_ctx)
    return stdlib_ctx


def _resolveClientSSLContext(
    contextFactory: IOpenSSLContextFactory,
) -> _ssl_stdlib.SSLContext:
    """Resolve a client-side SSL context for use with asyncio."""
    pyopenssl_ctx = contextFactory.getContext()
    stdlib_ctx = _ssl_stdlib.SSLContext(_ssl_stdlib.PROTOCOL_TLS_CLIENT)
    # Twisted's pyOpenSSL factories do not configure hostname checking.
    stdlib_ctx.check_hostname = False
    with _certificate_files(contextFactory, required=False) as (cert_file, key_file):
        if cert_file is not None and key_file is not None:
            stdlib_ctx.load_cert_chain(certfile=cert_file, keyfile=key_file)
    _apply_parameters(stdlib_ctx, contextFactory, pyopenssl_ctx)
    return stdlib_ctx
