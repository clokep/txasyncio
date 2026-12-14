"""
SSL context resolution
"""

import _ssl as _ssl_mod
import ctypes
import ctypes.util
import os
import ssl as _ssl_stdlib
import sys
import tempfile
from typing import cast

from cryptography.hazmat.primitives import serialization
from cryptography.hazmat.primitives.asymmetric import dsa, ec, ed448, ed25519, rsa
from OpenSSL import SSL as _pyopenssl_ssl, crypto as _pyopenssl_crypto
from OpenSSL._util import ffi as _pyopenssl_ffi, lib as _pyopenssl_lib
from twisted.internet.interfaces import IOpenSSLContextFactory


def _resolveServerSSLContext(
    contextFactory: IOpenSSLContextFactory,
) -> _ssl_stdlib.SSLContext:
    """Resolve a server-side SSL context for use with asyncio."""
    try:
        ctx = contextFactory.getContext()
    except AttributeError:
        raise TypeError(
            f"Cannot convert {type(contextFactory).__name__} context "
            f"to stdlib ssl.SSLContext. "
            "Pass an ssl.SSLContext directly or an IOpenSSLContextFactory."
        )

    # pyOpenSSL Context — extract cert/key via CFFI/ctypes and build a
    # stdlib context.  pyOpenSSL's SSL.Context has no public getters for
    # the certificate or private key it wraps, so we poke at OpenSSL's
    # C API: SSL_get_certificate (via CFFI) and SSL_CTX_get0_privatekey
    # (via ctypes).

    if not hasattr(ctx, "_context"):
        raise TypeError(
            f"Cannot convert {type(contextFactory).__name__} context "
            f"({type(ctx).__name__}) to stdlib ssl.SSLContext. "
            "Pass an ssl.SSLContext directly instead."
        )

    ssl_ctx = ctx._context  # CFFI SSL_CTX*

    # --- Certificate ---------------------------------------------------
    # Create a temporary SSL object and use SSL_get_certificate to read
    # the server certificate from the SSL_CTX.
    ssl_obj = _pyopenssl_lib.SSL_new(ssl_ctx)
    if ssl_obj == _pyopenssl_ffi.NULL:
        raise TypeError("Failed to create temporary SSL object for cert extraction")
    try:
        cert_ptr = _pyopenssl_lib.SSL_get_certificate(ssl_obj)
        if cert_ptr == _pyopenssl_ffi.NULL:
            raise TypeError("pyOpenSSL Context has no certificate")
        _pyopenssl_lib.X509_up_ref(cert_ptr)
        x509 = _pyopenssl_crypto.X509.__new__(_pyopenssl_crypto.X509)
        x509._x509 = cert_ptr  # type: ignore[attr-defined]
        cert_pem = _pyopenssl_crypto.dump_certificate(
            _pyopenssl_crypto.FILETYPE_PEM, x509
        )
    finally:
        _pyopenssl_lib.SSL_free(ssl_obj)

    # --- Private key ---------------------------------------------------
    # pyOpenSSL's CFFI bindings don't expose SSL_CTX_get0_privatekey, so
    # we call it via ctypes against the system libssl.
    pkey_pem = _extract_private_key_pem(ssl_ctx)

    # --- Build stdlib context ------------------------------------------
    cert_path: str | None = None
    key_path: str | None = None
    try:
        cert_path = tempfile.mktemp(suffix=".pem")
        key_path = tempfile.mktemp(suffix=".pem")
        with open(cert_path, "wb") as f:
            f.write(cert_pem)
        with open(key_path, "wb") as f:
            f.write(pkey_pem)

        stdlib_ctx = _ssl_stdlib.SSLContext(_ssl_stdlib.PROTOCOL_TLS_SERVER)
        stdlib_ctx.load_cert_chain(certfile=cert_path, keyfile=key_path)
        return stdlib_ctx
    finally:
        if cert_path is not None:
            os.unlink(cert_path)
        if key_path is not None:
            os.unlink(key_path)


def _resolveClientSSLContext(
    contextFactory: IOpenSSLContextFactory,
) -> _ssl_stdlib.SSLContext:
    """Resolve a client-side SSL context for use with asyncio."""
    ctx = contextFactory.getContext()

    if isinstance(ctx, _ssl_stdlib.SSLContext):
        return ctx

    if not hasattr(ctx, "_context"):
        raise TypeError(
            f"Cannot convert {type(contextFactory).__name__} context "
            f"({type(ctx).__name__}) to stdlib ssl.SSLContext. "
            "Pass an ssl.SSLContext directly instead."
        )

    if ctx.get_verify_mode() != _pyopenssl_ssl.VERIFY_NONE:
        raise TypeError(
            "Cannot convert a pyOpenSSL Context that verifies the peer to "
            "stdlib ssl.SSLContext: the configured CA list is not readable. "
            "Pass an ssl.SSLContext directly instead."
        )

    stdlib_ctx = _ssl_stdlib.SSLContext(_ssl_stdlib.PROTOCOL_TLS_CLIENT)
    stdlib_ctx.check_hostname = False
    stdlib_ctx.verify_mode = _ssl_stdlib.CERT_NONE
    return stdlib_ctx


def _load_libssl() -> ctypes.CDLL:
    """Load a handle to the already-loaded libssl.

    Uses C{RTLD_NOLOAD} to avoid loading a second OpenSSL instance (which
    could cause symbol/version mismatches).  Python's C{_ssl} extension is
    linked against the same libssl as pyOpenSSL/cryptography, but its file
    path is not always exposed (e.g. some venv/build layouts).
    """

    rtld_noload = getattr(os, "RTLD_NOLOAD", 0x10 if sys.platform == "darwin" else 0x4)

    candidates: list[object] = []
    ssl_file = getattr(_ssl_mod, "__file__", None)
    if ssl_file:
        candidates.append(ssl_file)
    spec = getattr(_ssl_mod, "__spec__", None)
    origin = getattr(spec, "origin", None) if spec is not None else None
    if origin and origin not in candidates:
        candidates.append(origin)

    # Prefer the process-global symbol table (no new load) when available.
    candidates.append(None)

    found = ctypes.util.find_library("ssl")
    if found and found not in candidates:
        # On macOS this may return a nonexistent /usr/lib/libssl.dylib path;
        # attempting to load it is harmless here because we only try candidates.
        candidates.append(found)

    for name in (
        "libssl.so.3",
        "libssl.so.1.1",
        "libssl.so",
        "libssl.3.dylib",
        "libssl.1.1.dylib",
    ):
        if name not in candidates:
            candidates.append(name)

    last_error: Exception | None = None
    for candidate in candidates:
        try:
            lib = (
                ctypes.CDLL(candidate, mode=rtld_noload)
                if candidate is not None
                else ctypes.CDLL(None)
            )
            # Ensure the symbol we need is present before accepting this handle.
            _ = lib.SSL_CTX_get0_privatekey
        except (OSError, AttributeError) as e:
            last_error = e
            continue
        return lib

    raise RuntimeError(
        "Could not locate an already-loaded libssl providing SSL_CTX_get0_privatekey. "
        "This is required to extract a private key from a pyOpenSSL context; "
        "pass an ssl.SSLContext directly instead."
    ) from last_error


def _extract_private_key_pem(ssl_ctx: IOpenSSLContextFactory) -> bytes:
    """Extract the private key PEM from an OpenSSL SSL_CTX pointer.

    Uses ctypes to call C{SSL_CTX_get0_privatekey} via the same
    libssl that Python's C{_ssl} module uses (accessed through
    C{RTLD_NOLOAD} to avoid loading a second OpenSSL instance).
    """

    ssl_lib = _load_libssl()
    ssl_lib.SSL_CTX_get0_privatekey.restype = ctypes.c_void_p
    ssl_lib.SSL_CTX_get0_privatekey.argtypes = [ctypes.c_void_p]

    addr = int(_pyopenssl_ffi.cast("uintptr_t", ssl_ctx))
    pkey_ptr = ssl_lib.SSL_CTX_get0_privatekey(ctypes.c_void_p(addr))
    if not pkey_ptr:
        raise TypeError("pyOpenSSL Context has no private key")

    pkey = _pyopenssl_crypto.PKey.__new__(_pyopenssl_crypto.PKey)
    pkey._pkey = _pyopenssl_ffi.cast("EVP_PKEY *", pkey_ptr)  # type: ignore[attr-defined]

    key = cast(
        rsa.RSAPrivateKey
        | dsa.DSAPrivateKey
        | ec.EllipticCurvePrivateKey
        | ed25519.Ed25519PrivateKey
        | ed448.Ed448PrivateKey,
        pkey.to_cryptography_key(),
    )
    return key.private_bytes(
        serialization.Encoding.PEM,
        serialization.PrivateFormat.TraditionalOpenSSL,
        serialization.NoEncryption(),
    )
