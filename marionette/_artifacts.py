"""
Artifact storage backends.

``ArtifactStore`` is a protocol; implement it to connect any blob store.
Three built-in implementations cover the most common scenarios:

    MemoryArtifactStore   – zero-config, process-scoped (default)
    LocalArtifactStore    – durable, filesystem-backed
    S3ArtifactStore       – production, AWS S3 / S3-compatible
"""

from __future__ import annotations

import io
import uuid
from pathlib import Path
from typing import Protocol, runtime_checkable

from marionette._types import Artifact


# ---------------------------------------------------------------------------
# Protocol
# ---------------------------------------------------------------------------


@runtime_checkable
class ArtifactStore(Protocol):
    """
    Pluggable blob store for execution artifacts.

    All methods are synchronous; async variants are left to subclasses that
    wrap an async HTTP client.  The ``Runtime`` calls these from a thread
    pool when the session is async.

    Implementors must guarantee:
    - ``put`` is idempotent for the same ``artifact_id``.
    - ``fetch`` raises ``KeyError`` for unknown IDs.
    - ``delete`` is a no-op for unknown IDs.
    """

    def put(self, artifact_id: str, data: bytes, *, mime_type: str = "application/octet-stream") -> str:
        """
        Store ``data`` and return a URI that can be used to retrieve it.

        The URI may be an ``s3://`` URL, a ``file://`` path, or any scheme
        the application understands.  It is surfaced as ``Artifact.uri``.
        """
        ...

    def fetch(self, artifact_id: str) -> bytes:
        """Retrieve previously stored data by its artifact ID."""
        ...

    def delete(self, artifact_id: str) -> None:
        """Remove an artifact; no-op if it does not exist."""
        ...

    def exists(self, artifact_id: str) -> bool:
        """Return ``True`` if the artifact is available."""
        ...


# ---------------------------------------------------------------------------
# MemoryArtifactStore  (default – zero config)
# ---------------------------------------------------------------------------


class MemoryArtifactStore:
    """
    In-process artifact store.  Data lives in a plain dict.

    Suitable for tests, notebooks, and any workflow where artifacts do not
    need to outlive the Python process.  Produces ``memory://`` URIs.
    """

    def __init__(self) -> None:
        self._blobs: dict[str, bytes] = {}
        self._mimes: dict[str, str] = {}

    def put(self, artifact_id: str, data: bytes, *, mime_type: str = "application/octet-stream") -> str:
        self._blobs[artifact_id] = data
        self._mimes[artifact_id] = mime_type
        return f"memory://{artifact_id}"

    def fetch(self, artifact_id: str) -> bytes:
        try:
            return self._blobs[artifact_id]
        except KeyError:
            raise KeyError(f"Artifact not found: {artifact_id!r}") from None

    def delete(self, artifact_id: str) -> None:
        self._blobs.pop(artifact_id, None)
        self._mimes.pop(artifact_id, None)

    def exists(self, artifact_id: str) -> bool:
        return artifact_id in self._blobs

    def __len__(self) -> int:
        return len(self._blobs)


# ---------------------------------------------------------------------------
# LocalArtifactStore  (durable, filesystem)
# ---------------------------------------------------------------------------


class LocalArtifactStore:
    """
    Filesystem-backed artifact store.  Each artifact is a single file
    inside ``root``.  Produces ``file://`` URIs.

    Parameters
    ----------
    root:
        Directory in which to store artifact files.  Created if absent.

    Example::

        store = LocalArtifactStore(Path("./artifacts"))
    """

    def __init__(self, root: Path | str) -> None:
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)

    def _path(self, artifact_id: str) -> Path:
        return self.root / artifact_id

    def put(self, artifact_id: str, data: bytes, *, mime_type: str = "application/octet-stream") -> str:
        path = self._path(artifact_id)
        path.write_bytes(data)
        return path.as_uri()

    def fetch(self, artifact_id: str) -> bytes:
        path = self._path(artifact_id)
        if not path.exists():
            raise KeyError(f"Artifact not found: {artifact_id!r}")
        return path.read_bytes()

    def delete(self, artifact_id: str) -> None:
        path = self._path(artifact_id)
        if path.exists():
            path.unlink()

    def exists(self, artifact_id: str) -> bool:
        return self._path(artifact_id).exists()


# ---------------------------------------------------------------------------
# S3ArtifactStore  (production)
# ---------------------------------------------------------------------------


class S3ArtifactStore:
    """
    AWS S3 (or any S3-compatible) artifact store.  Produces ``s3://`` URIs.

    ``boto3`` is a soft dependency; it is imported lazily on first use so
    that projects not using S3 do not need it installed.

    Parameters
    ----------
    bucket:
        Target S3 bucket name.
    prefix:
        Optional key prefix (e.g. ``"sessions/"``).
    client:
        Pre-configured ``boto3.client("s3")`` instance.  When ``None``, a
        default client is constructed from the environment (``AWS_*`` env
        vars, ``~/.aws/credentials``, instance profile, …).
    endpoint_url:
        Override for S3-compatible stores (MinIO, Cloudflare R2, …).

    Example::

        store = S3ArtifactStore(
            bucket="my-artifacts",
            prefix="prod/",
            endpoint_url="https://minio.internal:9000",
        )
    """

    def __init__(
        self,
        bucket: str,
        *,
        prefix: str = "",
        client: object | None = None,
        endpoint_url: str | None = None,
    ) -> None:
        self.bucket = bucket
        self.prefix = prefix
        self._client = client
        self._endpoint_url = endpoint_url

    def _get_client(self) -> object:
        if self._client is None:
            try:
                import boto3  # type: ignore[import]
            except ImportError as exc:
                raise ImportError(
                    "boto3 is required for S3ArtifactStore. "
                    "Install it with: pip install boto3"
                ) from exc
            kwargs = {}
            if self._endpoint_url:
                kwargs["endpoint_url"] = self._endpoint_url
            self._client = boto3.client("s3", **kwargs)
        return self._client

    def _key(self, artifact_id: str) -> str:
        return f"{self.prefix}{artifact_id}"

    def put(self, artifact_id: str, data: bytes, *, mime_type: str = "application/octet-stream") -> str:
        client = self._get_client()
        key = self._key(artifact_id)
        client.put_object(  # type: ignore[attr-defined]
            Bucket=self.bucket,
            Key=key,
            Body=data,
            ContentType=mime_type,
        )
        return f"s3://{self.bucket}/{key}"

    def fetch(self, artifact_id: str) -> bytes:
        client = self._get_client()
        response = client.get_object(  # type: ignore[attr-defined]
            Bucket=self.bucket,
            Key=self._key(artifact_id),
        )
        return response["Body"].read()

    def delete(self, artifact_id: str) -> None:
        client = self._get_client()
        client.delete_object(  # type: ignore[attr-defined]
            Bucket=self.bucket,
            Key=self._key(artifact_id),
        )

    def exists(self, artifact_id: str) -> bool:
        client = self._get_client()
        try:
            client.head_object(Bucket=self.bucket, Key=self._key(artifact_id))  # type: ignore[attr-defined]
            return True
        except Exception:
            return False
