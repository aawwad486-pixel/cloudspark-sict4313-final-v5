"""Storage abstraction: local folder or S3-compatible object store.

Two backends are supported:

* ``local`` - a directory on the machine running the web app. Useful for a
  single-machine demo and for automated tests.
* ``s3``    - any S3-compatible object store (AWS S3, MinIO, Wasabi, ...).
  Spark reads and writes it through the ``s3a://`` filesystem. It has not been
  run for this submission.

Keys are always relative POSIX paths such as ``datasets/ds-1234/raw.csv``.
"""

from __future__ import annotations

import shutil
import tempfile
from pathlib import Path
from urllib.parse import unquote, urlparse
from typing import Iterator

from .config import Settings


class Storage:
    """Interface implemented by every backend."""

    backend = "base"

    def save_file(self, local_path: Path | str, key: str) -> int:  # pragma: no cover - interface
        raise NotImplementedError

    def save_bytes(self, data: bytes, key: str) -> int:  # pragma: no cover - interface
        raise NotImplementedError

    def fetch_to(self, key: str, dest: Path | str) -> Path:  # pragma: no cover - interface
        raise NotImplementedError

    def read_bytes(self, key: str) -> bytes:  # pragma: no cover - interface
        raise NotImplementedError

    def exists(self, key: str) -> bool:  # pragma: no cover - interface
        raise NotImplementedError

    def size(self, key: str) -> int:  # pragma: no cover - interface
        raise NotImplementedError

    def delete_prefix(self, prefix: str) -> None:  # pragma: no cover - interface
        raise NotImplementedError

    def spark_uri(self, key: str) -> str:  # pragma: no cover - interface
        raise NotImplementedError

    def key_from_uri(self, uri: str) -> str:  # pragma: no cover - interface
        """Inverse of spark_uri; a plain key is returned unchanged."""

        raise NotImplementedError

    def list_keys(self, prefix: str = "") -> list[str]:  # pragma: no cover - interface
        raise NotImplementedError


class LocalStorage(Storage):
    """Filesystem backend used for development and single-machine runs."""

    backend = "local"

    def __init__(self, root: Path):
        self.root = Path(root)
        self.root.mkdir(parents=True, exist_ok=True)

    def _abs(self, key: str) -> Path:
        path = (self.root / key.lstrip("/")).resolve()
        if not path.is_relative_to(self.root.resolve()):
            raise ValueError(f"key escapes storage root: {key}")
        return path

    def save_file(self, local_path, key):
        dest = self._abs(key)
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(local_path, dest)
        return dest.stat().st_size

    def save_bytes(self, data, key):
        dest = self._abs(key)
        dest.parent.mkdir(parents=True, exist_ok=True)
        dest.write_bytes(data)
        return len(data)

    def fetch_to(self, key, dest):
        dest = Path(dest)
        dest.parent.mkdir(parents=True, exist_ok=True)
        shutil.copyfile(self._abs(key), dest)
        return dest

    def read_bytes(self, key):
        return self._abs(key).read_bytes()

    def exists(self, key):
        """True for one stored object; a folder is a prefix, see list_keys."""

        return self._abs(key).is_file()

    def size(self, key):
        path = self._abs(key)
        if path.is_dir():
            return sum(p.stat().st_size for p in path.rglob("*") if p.is_file())
        return path.stat().st_size if path.exists() else 0

    def delete_prefix(self, prefix):
        target = self._abs(prefix)
        if target.is_dir():
            shutil.rmtree(target, ignore_errors=True)
        elif target.exists():
            target.unlink()

    def spark_uri(self, key):
        return self._abs(key).as_uri()

    def key_from_uri(self, uri):
        parsed = urlparse(uri)
        if parsed.scheme != "file":
            return uri
        path = Path(unquote(parsed.path)).resolve()
        root = self.root.resolve()
        if not path.is_relative_to(root):
            raise ValueError(f"not in this storage: {uri}")
        return path.relative_to(root).as_posix()

    def local_path(self, key) -> Path:
        return self._abs(key)

    def list_keys(self, prefix=""):
        base = self._abs(prefix) if prefix else self.root
        if base.is_file():
            return [prefix]
        return sorted(
            str(p.relative_to(self.root)) for p in base.rglob("*") if p.is_file()
        )


class S3Storage(Storage):
    """S3-compatible object storage backend (AWS S3, MinIO, ...)."""

    backend = "s3"

    def __init__(self, settings: Settings):
        import boto3  # imported lazily so local-only installs stay light
        from botocore.config import Config

        self.bucket = settings.s3_bucket
        self.prefix = settings.s3_prefix.strip("/")
        self.client = boto3.client(
            "s3",
            endpoint_url=settings.s3_endpoint_url or None,
            region_name=settings.s3_region,
            aws_access_key_id=settings.s3_access_key or None,
            aws_secret_access_key=settings.s3_secret_key or None,
            config=Config(s3={"addressing_style": "path" if settings.s3_path_style else "auto"}),
        )
        if settings.s3_endpoint_url:
            self._ensure_bucket()

    def _ensure_bucket(self) -> None:
        """Create the bucket on a self-hosted store (MinIO) the first time."""

        from botocore.exceptions import ClientError

        try:
            self.client.head_bucket(Bucket=self.bucket)
        except ClientError as exc:
            if exc.response["Error"]["Code"] not in ("404", "NoSuchBucket"):
                raise
            self.client.create_bucket(Bucket=self.bucket)

    def _full(self, key: str) -> str:
        key = key.lstrip("/")
        return f"{self.prefix}/{key}" if self.prefix else key

    def save_file(self, local_path, key):
        self.client.upload_file(str(local_path), self.bucket, self._full(key))
        return Path(local_path).stat().st_size

    def save_bytes(self, data, key):
        self.client.put_object(Bucket=self.bucket, Key=self._full(key), Body=data)
        return len(data)

    def fetch_to(self, key, dest):
        dest = Path(dest)
        dest.parent.mkdir(parents=True, exist_ok=True)
        self.client.download_file(self.bucket, self._full(key), str(dest))
        return dest

    def read_bytes(self, key):
        response = self.client.get_object(Bucket=self.bucket, Key=self._full(key))
        return response["Body"].read()

    def exists(self, key):
        try:
            self.client.head_object(Bucket=self.bucket, Key=self._full(key))
            return True
        except Exception:
            return False

    def size(self, key):
        try:
            return int(self.client.head_object(Bucket=self.bucket, Key=self._full(key))["ContentLength"])
        except Exception:
            return self._prefix_size(key)

    def _prefix_size(self, key):
        paginator = self.client.get_paginator("list_objects_v2")
        prefix = self._full(key).rstrip("/") + "/"
        return sum(
            item["Size"]
            for page in paginator.paginate(Bucket=self.bucket, Prefix=prefix)
            for item in page.get("Contents", [])
        )

    def delete_prefix(self, prefix):
        full = self._full(prefix)
        paginator = self.client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=self.bucket, Prefix=full):
            keys = [{"Key": item["Key"]} for item in page.get("Contents", [])]
            if keys:
                self.client.delete_objects(Bucket=self.bucket, Delete={"Objects": keys})

    def spark_uri(self, key):
        return f"s3a://{self.bucket}/{self._full(key)}"

    def key_from_uri(self, uri):
        parsed = urlparse(uri)
        if parsed.scheme not in ("s3", "s3a"):
            return uri
        path = unquote(parsed.path).lstrip("/")
        base = f"{self.prefix}/" if self.prefix else ""
        if parsed.netloc != self.bucket or not path.startswith(base):
            raise ValueError(f"not in this storage: {uri}")
        return path[len(base):]

    def list_keys(self, prefix=""):
        full = self._full(prefix)
        keys: list[str] = []
        paginator = self.client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=self.bucket, Prefix=full):
            for item in page.get("Contents", []):
                key = item["Key"]
                if self.prefix and key.startswith(self.prefix + "/"):
                    key = key[len(self.prefix) + 1 :]
                keys.append(key)
        return sorted(keys)


def build_storage(settings: Settings) -> Storage:
    if settings.storage_backend == "s3":
        return S3Storage(settings)
    return LocalStorage(settings.local_storage_dir)
