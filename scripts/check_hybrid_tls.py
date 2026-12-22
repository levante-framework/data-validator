#!/usr/bin/env python3
"""Fail unless this interpreter can offer TLS 1.3 X25519MLKEM768 and still fall back."""

from __future__ import annotations

import socket
import ssl
import sys


HYBRID_HOST = "127.0.0.1"
HYBRID_PORT = 9443
FALLBACK_HOST = "api.airtable.com"


def _connect(host: str, port: int, server_hostname: str, *, verify: bool) -> ssl.SSLSocket:
    ctx = ssl.create_default_context()
    if not verify:
        ctx.check_hostname = False
        ctx.verify_mode = ssl.CERT_NONE
    sock = socket.create_connection((host, port), timeout=10)
    return ctx.wrap_socket(sock, server_hostname=server_hostname)


def main() -> int:
    openssl = ssl.OPENSSL_VERSION
    if ssl.OPENSSL_VERSION_INFO < (3, 5):
        print(f"OpenSSL {openssl} cannot offer X25519MLKEM768", file=sys.stderr)
        return 1

    try:
        with _connect(HYBRID_HOST, HYBRID_PORT, "localhost", verify=False) as ssock:
            print(f"hybrid-only {ssock.version()} {ssock.cipher()} openssl={openssl}")
    except ssl.SSLError as exc:
        print(f"hybrid-only handshake failed: {exc}", file=sys.stderr)
        return 1

    try:
        with _connect(FALLBACK_HOST, 443, FALLBACK_HOST, verify=True) as ssock:
            print(f"classical-fallback {FALLBACK_HOST} {ssock.version()} {ssock.cipher()}")
    except OSError as exc:
        print(f"classical fallback handshake failed: {exc}", file=sys.stderr)
        return 1

    return 0


if __name__ == "__main__":
    raise SystemExit(main())
