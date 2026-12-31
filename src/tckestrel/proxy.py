"""How long the storage proxy in ``X509_USER_PROXY`` is still good for."""

from __future__ import annotations

import shutil
import ssl
import subprocess
import time
from functools import lru_cache
from pathlib import Path


class ProxyError(RuntimeError):
    """The proxy cannot be read, or ends before a job would."""


def require_proxy_time(path: Path, need_s: int) -> None:
    """Refuse a proxy that ends less than ``need_s`` from now."""
    stat = path.stat()
    left = _expiry(path, stat.st_mtime_ns, stat.st_size) - time.time()
    if left < need_s:
        state = "has expired" if left <= 0 else f"has {left / 3600:.1f} h left"
        raise ProxyError(
            f"the proxy {path} {state}, and a job needs {need_s / 3600:.1f} h. "
            "Renew it with voms-proxy-init; the next pass reads it again"
        )


@lru_cache(maxsize=4)
def _expiry(path: Path, mtime_ns: int, size: int) -> float:
    """When the first of certificate and VOMS attributes ends.

    One pass asks once per job, so the answer is kept until the file changes.
    """
    del mtime_ns, size
    code, text = _run(["openssl", "x509", "-in", str(path), "-noout", "-enddate"])
    if code != 0 or not text.startswith("notAfter="):
        raise ProxyError(f"openssl cannot read the proxy {path}")
    end = float(ssl.cert_time_to_seconds(text.removeprefix("notAfter=")))
    # The attributes can end first. openssl does not show them.
    if shutil.which("voms-proxy-info"):
        now = time.time()
        code, text = _run(["voms-proxy-info", "-file", str(path), "-actimeleft"])
        if code == 0 and text.isdigit():
            end = min(end, now + int(text))
    return end


def _run(command: list[str]) -> tuple[int, str]:
    try:
        done = subprocess.run(
            command, check=False, capture_output=True, text=True, timeout=30
        )
    except (OSError, subprocess.TimeoutExpired) as exc:
        raise ProxyError(f"{command[0]} did not run: {exc}") from exc
    return done.returncode, done.stdout.strip()
