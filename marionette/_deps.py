"""
Dependency managers – install packages into session virtual environments.

``DependencyManager`` is a protocol; implement it to integrate with any
package management system.

Built-in implementations:

    PipDependencyManager  – pip (default, no extra dependencies)
    UvDependencyManager   – uv (10–100× faster installs when available)
"""

from __future__ import annotations

from dataclasses import dataclass, field
from pathlib import Path
from typing import Protocol, runtime_checkable


# ---------------------------------------------------------------------------
# Protocol
# ---------------------------------------------------------------------------


@runtime_checkable
class DependencyManager(Protocol):
    """
    Manages package installation for a session's virtual environment.

    Each session gets an isolated venv whose lifecycle matches the session.
    ``pre_install`` packages are installed at session start; subsequent
    calls to ``session.install()`` delegate to ``install_packages``.
    """

    async def create_venv(self, path: Path) -> None:
        """Create a virtual environment at ``path``."""
        ...

    async def install_packages(
        self,
        packages: list[str],
        *,
        venv: Path,
        upgrade: bool = False,
    ) -> None:
        """Install ``packages`` into the venv at ``venv``."""
        ...

    async def list_packages(self, venv: Path) -> dict[str, str]:
        """Return ``{package_name: version}`` for every installed package."""
        ...


# ---------------------------------------------------------------------------
# PipDependencyManager  (default)
# ---------------------------------------------------------------------------


class PipDependencyManager:
    """
    Uses ``pip`` for package management.  Works everywhere Python ships.

    Security
    --------
    ``allowed_packages`` and ``denied_packages`` are enforced *before* any
    ``pip`` subprocess is spawned; denials raise ``DependencyError`` without
    network access.

    Parameters
    ----------
    index_url:
        Primary package index URL.  Defaults to PyPI.
    extra_index_urls:
        Additional index URLs consulted in order.
    trusted_hosts:
        Hosts whose TLS certificates are not verified (use with caution).
    pre_install:
        Packages installed at session creation time before any user code
        runs (e.g. ``["pandas==2.2", "numpy>=1.26"]``).
    allowed_packages:
        Whitelist of package names.  ``None`` → all packages allowed.
        Names are normalised (lower-case, hyphens/underscores equated).
    denied_packages:
        Blacklist checked first, overrides ``allowed_packages``.
    no_deps:
        Pass ``--no-deps`` to pip to skip transitive dependency resolution.
        Useful in air-gapped environments with pre-populated caches.

    Example::

        mgr = PipDependencyManager(
            pre_install=["pandas", "matplotlib"],
            allowed_packages=["pandas", "numpy", "matplotlib", "scikit-learn"],
            denied_packages=["paramiko", "cryptography"],
        )
    """

    def __init__(
        self,
        *,
        index_url: str | None = None,
        extra_index_urls: list[str] | None = None,
        trusted_hosts: list[str] | None = None,
        pre_install: list[str] | None = None,
        allowed_packages: list[str] | None = None,
        denied_packages: list[str] | None = None,
        no_deps: bool = False,
    ) -> None:
        self.index_url = index_url
        self.extra_index_urls = extra_index_urls or []
        self.trusted_hosts = trusted_hosts or []
        self.pre_install = pre_install or []
        self.allowed_packages = (
            {_normalise(p) for p in allowed_packages}
            if allowed_packages is not None
            else None
        )
        self.denied_packages = {_normalise(p) for p in (denied_packages or [])}
        self.no_deps = no_deps

    def check_allowed(self, package: str) -> None:
        """
        Raise ``DependencyError`` if ``package`` is not permitted.

        Called by the runtime before every ``session.install()`` call.
        """
        from marionette._types import DependencyError

        name = _normalise(package.split("==")[0].split(">=")[0].split("<=")[0])
        if name in self.denied_packages:
            raise DependencyError(f"Package {package!r} is on the deny list")
        if self.allowed_packages is not None and name not in self.allowed_packages:
            raise DependencyError(
                f"Package {package!r} is not on the allow list. "
                f"Allowed: {sorted(self.allowed_packages)}"
            )

    def __repr__(self) -> str:
        parts = []
        if self.pre_install:
            parts.append(f"pre_install={self.pre_install}")
        if self.allowed_packages is not None:
            parts.append(f"allowed={len(self.allowed_packages)}")
        return f"PipDependencyManager({', '.join(parts)})"


# ---------------------------------------------------------------------------
# UvDependencyManager
# ---------------------------------------------------------------------------


class UvDependencyManager:
    """
    Uses ``uv`` for ultra-fast package management.

    ``uv`` is typically 10–100× faster than pip, making it the recommended
    choice for ephemeral session venvs that are created and destroyed
    frequently (e.g. in test suites or CI pipelines).

    ``uv`` must be installed separately: ``pip install uv`` or
    ``curl -LsSf https://astral.sh/uv/install.sh | sh``.

    Parameters
    ----------
    uv_path:
        Path to the ``uv`` executable.  Defaults to ``"uv"`` (resolved via
        ``PATH``).
    pre_install:
        Packages installed at session creation time.
    allowed_packages:
        Package name whitelist.  ``None`` → all packages allowed.
    denied_packages:
        Package name blacklist.
    python_version:
        Python version for venv creation, e.g. ``"3.12"``.

    Example::

        mgr = UvDependencyManager(
            python_version="3.12",
            pre_install=["pandas", "numpy"],
        )
    """

    def __init__(
        self,
        *,
        uv_path: str | Path = "uv",
        pre_install: list[str] | None = None,
        allowed_packages: list[str] | None = None,
        denied_packages: list[str] | None = None,
        python_version: str | None = None,
    ) -> None:
        self.uv_path = Path(uv_path)
        self.pre_install = pre_install or []
        self.allowed_packages = (
            {_normalise(p) for p in allowed_packages}
            if allowed_packages is not None
            else None
        )
        self.denied_packages = {_normalise(p) for p in (denied_packages or [])}
        self.python_version = python_version

    def __repr__(self) -> str:
        return f"UvDependencyManager(uv={self.uv_path}, python={self.python_version or 'default'})"


# ---------------------------------------------------------------------------
# Helpers
# ---------------------------------------------------------------------------


def _normalise(name: str) -> str:
    """Normalise a package name per PEP 503."""
    return name.lower().replace("-", "_").replace(".", "_")
