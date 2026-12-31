"""Fetch and cache the xrdhover release binary for Condor transfer."""

from __future__ import annotations

import json
import os
import shutil
import tarfile
import tempfile
import urllib.request
from dataclasses import dataclass
from pathlib import Path
from typing import Callable
from urllib.error import URLError

from tckestrel.config import (
    ALLOWED_ARCH,
    ARTIFACT_ARCH,
    DEFAULT_XRDHOVER_VERSION,
    Config,
)

DEFAULT_VERSION = DEFAULT_XRDHOVER_VERSION
# Artifact name is arch-only. The GitHub linux-amd64 tarball is an AlmaLinux 9
# build (glibc 2.34). That matches required_os=rhel9. Do not rename this string
# and do not fetch an el10 binary under this name.
DEFAULT_ARCH = "linux-amd64"
EXPECTED_BUILD_OS = {
    DEFAULT_ARCH: "el9-amd64",
    "linux-aarch64": "el9-aarch64",
}
DEFAULT_DIR = Path("vendor") / "xrdhover"
# Longest silence on one connection, not the whole download.
HTTP_TIMEOUT_S = 60.0
LATEST_API = "https://api.github.com/repos/dynamic-entropy/xrdhover/releases/latest"
RELEASE_URL = (
    "https://github.com/dynamic-entropy/xrdhover/releases/download/"
    "v{version}/xrdhover-{version}-{arch}.tar.gz"
)

Downloader = Callable[[str, Path], None]
VersionResolver = Callable[[str], str]


class PayloadError(RuntimeError):
    """Release binary could not be resolved or fetched."""


@dataclass(frozen=True)
class Payload:
    path: Path
    version: str
    arch: str
    fetched: bool


def default_payload_dir(home: Path) -> Path:
    """Release cache under the campaign home, which the schedd can read."""
    return home / DEFAULT_DIR


def artifact_arch(raw: str) -> str:
    """Map a Condor or GitHub arch name to the xrdhover tarball suffix."""
    text = raw.strip()
    if text in ARTIFACT_ARCH.values():
        return text
    condor = ALLOWED_ARCH.get(text)
    if condor is not None:
        return ARTIFACT_ARCH[condor]
    raise PayloadError(
        "arch must be linux-amd64, linux-aarch64, X86_64, or aarch64, "
        f"not {raw!r}"
    )


def payload_arch(config: Config) -> str:
    """GitHub artifact arch that matches ``submit.requirements.arch``."""
    return ARTIFACT_ARCH[config.submit.requirements.arch]


def release_url(version: str, arch: str) -> str:
    return RELEASE_URL.format(version=version, arch=arch)


def resolve_release_version(requested: str) -> str:
    text = requested.strip()
    if not text:
        raise PayloadError("xrdhover_version is empty")
    if text.lower() != "latest":
        return text.lstrip("v")
    request = urllib.request.Request(
        LATEST_API,
        headers={
            "Accept": "application/vnd.github+json",
            "User-Agent": "tckestrel",
        },
    )
    try:
        with urllib.request.urlopen(request, timeout=HTTP_TIMEOUT_S) as response:
            data = json.loads(response.read().decode())
    except (URLError, OSError, json.JSONDecodeError, UnicodeDecodeError) as exc:
        raise PayloadError(f"could not resolve latest xrdhover release: {exc}") from exc
    tag = str(data.get("tag_name") or "").strip()
    if not tag:
        raise PayloadError("latest xrdhover release has no tag_name")
    return tag.lstrip("v")


def payload_root(config: Config) -> Path:
    return default_payload_dir(config.home)


def cached_binary(config: Config, arch: str, version: str) -> Path:
    return payload_root(config) / version / arch / "xrdhover"


def _inside_home(path: Path, home: Path) -> bool:
    try:
        path.resolve().relative_to(home.resolve())
    except ValueError:
        return False
    return True


def payload_for_schedd(config: Config, payload: Payload) -> Payload:
    """Return a binary under the campaign home that this process can read.

    ``condor_submit`` hands that path to the schedd. A file outside the home
    is copied in first. The read runs before submit.
    """
    home = config.home.resolve()
    path = payload.path
    if not _inside_home(path, home):
        dest = default_payload_dir(home) / payload.version / payload.arch / "xrdhover"
        dest.parent.mkdir(parents=True, exist_ok=True)
        try:
            shutil.copy2(path, dest)
        except OSError as exc:
            raise PayloadError(f"could not copy xrdhover into {home}: {exc}") from exc
        dest.chmod(0o755)
        path = dest
        if not _inside_home(path, home):
            raise PayloadError(
                f"xrdhover at {path} resolves outside the campaign home {home}"
            )
    path = path.resolve()
    try:
        with path.open("rb") as handle:
            handle.read(1)
    except OSError as exc:
        raise PayloadError(
            f"xrdhover must be readable under the campaign home before submit: {path}: {exc}"
        ) from exc
    return Payload(
        path=path,
        version=payload.version,
        arch=payload.arch,
        fetched=payload.fetched,
    )


def payload_path(config: Config, arch: str, version: str) -> Path:
    return cached_binary(config, arch, version)


def download_url(url: str, dest: Path) -> None:
    dest.parent.mkdir(parents=True, exist_ok=True)
    with urllib.request.urlopen(url, timeout=HTTP_TIMEOUT_S) as response, dest.open("wb") as handle:
        shutil.copyfileobj(response, handle)


def _build_os_member_name(binary_name: str) -> str:
    path = Path(binary_name)
    if path.parent.name == "bin":
        return str(path.parent.parent / "BUILD_OS")
    return str(path.parent / "BUILD_OS")


def _require_build_os(archive: tarfile.TarFile, binary_member: tarfile.TarInfo, arch: str) -> None:
    expected = EXPECTED_BUILD_OS.get(arch)
    if expected is None:
        return
    marker_name = _build_os_member_name(binary_member.name)
    try:
        marker = archive.getmember(marker_name)
    except KeyError:
        return
    extracted = archive.extractfile(marker)
    if extracted is None:
        raise PayloadError(f"tarball BUILD_OS is not a file: {marker_name}")
    text = extracted.read().decode().strip()
    if text != expected:
        raise PayloadError(
            f"{arch} must be an el9 build (BUILD_OS={text!r}, expected {expected!r}); "
            "do not ship an el10 binary to rhel9 glideins"
        )


def _install_from_tarball(tarball: Path, dest: Path, arch: str) -> None:
    with tarfile.open(tarball, "r:gz") as archive:
        member = next(
            (
                item
                for item in archive.getmembers()
                if item.isfile()
                and (
                    Path(item.name).name == "xrdhover"
                    and (item.name.endswith("/bin/xrdhover") or item.name == "xrdhover")
                )
            ),
            None,
        )
        if member is None:
            raise PayloadError(f"tarball has no xrdhover binary: {tarball}")
        _require_build_os(archive, member, arch)
        extracted = archive.extractfile(member)
        if extracted is None:
            raise PayloadError(f"tarball member is not a file: {member.name}")
        dest.parent.mkdir(parents=True, exist_ok=True)
        tmp = dest.with_name(dest.name + ".tmp")
        tmp.write_bytes(extracted.read())
        tmp.chmod(0o755)
        tmp.replace(dest)


def ensure_payload(
    config: Config,
    arch: str | None = None,
    *,
    download: Downloader = download_url,
    resolve: VersionResolver = resolve_release_version,
) -> Payload:
    chosen = artifact_arch(arch) if arch else payload_arch(config)
    version = resolve(config.payload.xrdhover_version)
    dest = payload_path(config, chosen, version)
    root = payload_root(config)
    if root.exists() and root.is_file():
        raise PayloadError(
            f"payload cache root is a file: {root}. Replace it with a directory"
        )
    if dest.is_file() and os.access(dest, os.X_OK):
        return Payload(path=dest, version=version, arch=chosen, fetched=False)
    if dest.is_file():
        dest.chmod(0o755)
        return Payload(path=dest, version=version, arch=chosen, fetched=False)

    url = release_url(version, chosen)
    try:
        with tempfile.TemporaryDirectory(prefix="tckestrel-xrdhover-") as tmp:
            tarball = Path(tmp) / "xrdhover.tar.gz"
            download(url, tarball)
            _install_from_tarball(tarball, dest, chosen)
    except PayloadError:
        raise
    except URLError as exc:
        raise PayloadError(f"download failed: {url}: {exc}") from exc
    except OSError as exc:
        raise PayloadError(f"download failed: {url}: {exc}") from exc
    if not dest.is_file():
        raise PayloadError(f"payload missing after fetch: {dest}")
    dest.chmod(0o755)
    return Payload(path=dest, version=version, arch=chosen, fetched=True)
