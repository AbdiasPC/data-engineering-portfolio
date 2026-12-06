"""Where the data lake lives: a local folder or an S3 bucket.

Pipelines talk to an ``ObjectStore`` and never care which one it is:

* ``file://data/lake`` — a folder on disk; the free default for local work;
* ``s3://bucket/prefix`` — S3 on AWS, or on a local emulator such as Floci
  when ``AWS_ENDPOINT_URL`` points at it.

Keys are always ``/``-separated paths relative to the store's root.

Nothing has to be created by hand: ``open_store`` creates the folder or the
bucket on first use.
"""

from pathlib import Path
from typing import Protocol
from urllib.parse import urlparse

import boto3
from botocore.exceptions import ClientError


class ObjectStore(Protocol):
    url: str

    def put(self, key: str, data: bytes) -> None: ...

    def get(self, key: str) -> bytes: ...

    def exists(self, key: str) -> bool: ...

    def delete(self, key: str) -> None:
        """Remove an object; missing objects are ignored."""
        ...

    def list(self, prefix: str = "") -> list[str]:
        """Return every key under ``prefix``, sorted."""
        ...


class LocalStore:
    """Objects as files under a root folder. Writes are atomic (temp file + rename)."""

    def __init__(self, root: str | Path) -> None:
        self.root = Path(root)
        self.url = f"file://{self.root}"

    def _path(self, key: str) -> Path:
        path = (self.root / key).resolve()
        if self.root.resolve() not in path.parents and path != self.root.resolve():
            raise ValueError(f"key {key!r} escapes the store root")
        return path

    def put(self, key: str, data: bytes) -> None:
        path = self._path(key)
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_name(f".{path.name}.tmp")
        tmp.write_bytes(data)
        tmp.replace(path)

    def get(self, key: str) -> bytes:
        return self._path(key).read_bytes()

    def exists(self, key: str) -> bool:
        return self._path(key).is_file()

    def delete(self, key: str) -> None:
        self._path(key).unlink(missing_ok=True)

    def list(self, prefix: str = "") -> list[str]:
        if not self.root.exists():
            return []
        keys = (
            p.relative_to(self.root).as_posix()
            for p in self.root.rglob("*")
            if p.is_file() and not p.name.startswith(".")
        )
        return sorted(k for k in keys if k.startswith(prefix))


class S3Store:
    """Objects in an S3 bucket under an optional prefix."""

    def __init__(self, bucket: str, prefix: str = "", client=None) -> None:
        self.bucket = bucket
        self.prefix = prefix.strip("/")
        self.client = client or boto3.client("s3")
        self.url = f"s3://{bucket}/{self.prefix}".rstrip("/")

    def check(self) -> None:
        """Fail clearly if the bucket doesn't exist (Terraform creates it)."""
        try:
            self.client.head_bucket(Bucket=self.bucket)
        except ClientError as error:
            raise MissingInfrastructure(
                f"bucket {self.bucket!r} doesn't exist or isn't reachable. The lake is "
                "created by Terraform: run `make infra-up` (Floci) first."
            ) from error

    def ensure(self) -> None:
        """Create the bucket if it doesn't exist yet (tests and throwaway setups only)."""
        try:
            self.client.head_bucket(Bucket=self.bucket)
        except ClientError:
            region = self.client.meta.region_name
            config = (
                {"CreateBucketConfiguration": {"LocationConstraint": region}}
                if region and region != "us-east-1"
                else {}
            )
            self.client.create_bucket(Bucket=self.bucket, **config)

    def _key(self, key: str) -> str:
        return f"{self.prefix}/{key}" if self.prefix else key

    def put(self, key: str, data: bytes) -> None:
        self.client.put_object(Bucket=self.bucket, Key=self._key(key), Body=data)

    def get(self, key: str) -> bytes:
        return self.client.get_object(Bucket=self.bucket, Key=self._key(key))["Body"].read()

    def exists(self, key: str) -> bool:
        response = self.client.list_objects_v2(Bucket=self.bucket, Prefix=self._key(key), MaxKeys=1)
        return any(o["Key"] == self._key(key) for o in response.get("Contents", []))

    def delete(self, key: str) -> None:
        self.client.delete_object(Bucket=self.bucket, Key=self._key(key))

    def list(self, prefix: str = "") -> list[str]:
        keys = []
        cut = len(self.prefix) + 1 if self.prefix else 0
        paginator = self.client.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=self.bucket, Prefix=self._key(prefix)):
            keys.extend(o["Key"][cut:] for o in page.get("Contents", []))
        return sorted(keys)


class MissingInfrastructure(RuntimeError):
    """A bucket or table the pipeline expects hasn't been created."""


def open_store(url: str, create: bool = False) -> ObjectStore:
    """Open ``file://path`` or ``s3://bucket/prefix``.

    An S3 bucket must already exist: infrastructure is Terraform's job, so the
    pipeline needs no permission to create buckets. ``create=True`` makes it
    instead, for tests and throwaway setups.
    """
    parsed = urlparse(url)
    if parsed.scheme == "file":
        return LocalStore(parsed.netloc + parsed.path)
    if parsed.scheme == "s3":
        store = S3Store(parsed.netloc, parsed.path)
        store.ensure() if create else store.check()
        return store
    raise ValueError(f"unsupported lake URL {url!r}; use file://… or s3://…")
