"""Load TLS material before serving. Clients always verify the upstream name."""

import ssl
import stat
from pathlib import Path


def server_tls(cert: Path, key: Path) -> ssl.SSLContext:
    mode = key.lstat().st_mode
    if not stat.S_ISREG(mode) or mode & 0o077:
        raise ValueError("expected a private TLS key file")
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_SERVER)
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    # Never prompt for an encrypted key in an unattended server.
    context.load_cert_chain(cert, key, password=b"")
    return context


def client_tls(ca: Path) -> ssl.SSLContext:
    context = ssl.SSLContext(ssl.PROTOCOL_TLS_CLIENT)
    context.minimum_version = ssl.TLSVersion.TLSv1_2
    context.load_verify_locations(cafile=ca)
    return context
