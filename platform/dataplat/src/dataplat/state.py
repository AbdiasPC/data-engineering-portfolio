"""Extraction state: each table's watermark, guarded by a lock.

Two implementations with the same contract:

* ``DynamoState`` — a DynamoDB table (``dynamodb://etl_control``), on AWS or
  a local emulator. Conditional writes make the lock safe across machines.
* ``LocalState`` — a JSON file per table (``file://data/state``), guarded by
  an OS file lock. Safe for processes on one machine; the free default.

The contract:

1. ``acquire(table, run_id)`` takes the table's lock or raises ``LockedError``
   if another run holds an unexpired one. It returns the current watermark.
2. ``commit(table, run_id, watermark, rows)`` moves the watermark and frees
   the lock, but only if this run still owns it.
3. ``release(table, run_id)`` frees the lock without moving the watermark,
   for runs that failed.
4. ``forget(table)`` drops the watermark and any lock, so the next run reads
   the table from the start (``retail.restart``).

Locks expire, so a crashed run can't block a table forever. Nothing has to
be created by hand: ``open_state`` creates the folder or the DynamoDB table on
first use.
"""

import fcntl
import json
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Protocol
from urllib.parse import urlparse

import boto3
from botocore.exceptions import ClientError

from dataplat.lake import MissingInfrastructure

LOCK_TTL = timedelta(minutes=20)


class LockedError(RuntimeError):
    """Another run holds the table's lock."""


class OwnershipError(RuntimeError):
    """This run no longer owns the lock it tried to commit with."""


class WatermarkState(Protocol):
    def acquire(self, table: str, run_id: str) -> datetime | None: ...

    def commit(self, table: str, run_id: str, watermark: datetime, rows: int) -> None: ...

    def release(self, table: str, run_id: str) -> None: ...

    def get(self, table: str) -> dict: ...

    def forget(self, table: str) -> None: ...


def _now() -> datetime:
    return datetime.now(UTC)


def _parse(value: str | None) -> datetime | None:
    return datetime.fromisoformat(value) if value else None


class LocalState:
    """Watermarks as JSON files, one per table, with an OS-level file lock."""

    def __init__(self, root: str | Path, lock_ttl: timedelta = LOCK_TTL) -> None:
        self.root = Path(root)
        self.lock_ttl = lock_ttl

    @contextmanager
    def _record(self, table: str) -> Iterator[dict]:
        self.root.mkdir(parents=True, exist_ok=True)
        path = self.root / f"{table}.json"
        with (self.root / f".{table}.lock").open("w") as guard:
            fcntl.flock(guard, fcntl.LOCK_EX)
            record = json.loads(path.read_text()) if path.exists() else {"table": table}
            yield record
            tmp = path.with_suffix(".tmp")
            tmp.write_text(json.dumps(record, indent=2, sort_keys=True))
            tmp.replace(path)

    def acquire(self, table: str, run_id: str) -> datetime | None:
        with self._record(table) as record:
            expires = _parse(record.get("lock_expires_at"))
            if record.get("lock_owner") and expires and expires > _now():
                raise LockedError(f"{table} is locked by run {record['lock_owner']}")
            record["lock_owner"] = run_id
            record["lock_expires_at"] = (_now() + self.lock_ttl).isoformat()
            return _parse(record.get("watermark"))

    def commit(self, table: str, run_id: str, watermark: datetime, rows: int) -> None:
        with self._record(table) as record:
            if record.get("lock_owner") != run_id:
                raise OwnershipError(f"run {run_id} doesn't own the lock on {table}")
            record.update(
                watermark=watermark.isoformat(),
                last_run_id=run_id,
                rows_last_run=rows,
                lock_owner=None,
                lock_expires_at=None,
            )

    def release(self, table: str, run_id: str) -> None:
        with self._record(table) as record:
            if record.get("lock_owner") == run_id:
                record.update(lock_owner=None, lock_expires_at=None)

    def get(self, table: str) -> dict:
        path = self.root / f"{table}.json"
        return json.loads(path.read_text()) if path.exists() else {"table": table}

    def forget(self, table: str) -> None:
        (self.root / f"{table}.json").unlink(missing_ok=True)


class DynamoState:
    """Watermarks in a DynamoDB table keyed by ``source_table``."""

    def __init__(self, table_name: str, client=None, lock_ttl: timedelta = LOCK_TTL) -> None:
        self.table_name = table_name
        self.client = client or boto3.client("dynamodb")
        self.lock_ttl = lock_ttl

    def check(self) -> None:
        """Fail clearly if the table doesn't exist (Terraform creates it)."""
        try:
            self.client.describe_table(TableName=self.table_name)
        except ClientError as error:
            raise MissingInfrastructure(
                f"table {self.table_name!r} doesn't exist or isn't reachable. The state "
                "table is created by Terraform: run `make infra-up` (Floci) first."
            ) from error

    def create_table(self) -> None:
        """Create the state table (on-demand billing) if it doesn't exist."""
        try:
            self.client.create_table(
                TableName=self.table_name,
                KeySchema=[{"AttributeName": "source_table", "KeyType": "HASH"}],
                AttributeDefinitions=[{"AttributeName": "source_table", "AttributeType": "S"}],
                BillingMode="PAY_PER_REQUEST",
            )
        except ClientError as error:
            if error.response["Error"]["Code"] != "ResourceInUseException":
                raise

    def acquire(self, table: str, run_id: str) -> datetime | None:
        now = _now()
        try:
            item = self.client.update_item(
                TableName=self.table_name,
                Key={"source_table": {"S": table}},
                UpdateExpression="SET lock_owner = :run, lock_expires_at = :expires",
                ConditionExpression="attribute_not_exists(lock_owner) OR lock_expires_at < :now",
                ExpressionAttributeValues={
                    ":run": {"S": run_id},
                    ":expires": {"S": (now + self.lock_ttl).isoformat()},
                    ":now": {"S": now.isoformat()},
                },
                ReturnValues="ALL_NEW",
            )["Attributes"]
        except ClientError as error:
            if error.response["Error"]["Code"] == "ConditionalCheckFailedException":
                raise LockedError(f"{table} is locked by another run") from error
            raise
        return _parse(item.get("watermark", {}).get("S"))

    def commit(self, table: str, run_id: str, watermark: datetime, rows: int) -> None:
        try:
            self.client.update_item(
                TableName=self.table_name,
                Key={"source_table": {"S": table}},
                UpdateExpression=(
                    "SET watermark = :wm, last_run_id = :run, rows_last_run = :rows "
                    "REMOVE lock_owner, lock_expires_at"
                ),
                ConditionExpression="lock_owner = :run",
                ExpressionAttributeValues={
                    ":wm": {"S": watermark.isoformat()},
                    ":run": {"S": run_id},
                    ":rows": {"N": str(rows)},
                },
            )
        except ClientError as error:
            if error.response["Error"]["Code"] == "ConditionalCheckFailedException":
                raise OwnershipError(f"run {run_id} doesn't own the lock on {table}") from error
            raise

    def release(self, table: str, run_id: str) -> None:
        try:
            self.client.update_item(
                TableName=self.table_name,
                Key={"source_table": {"S": table}},
                UpdateExpression="REMOVE lock_owner, lock_expires_at",
                ConditionExpression="lock_owner = :run",
                ExpressionAttributeValues={":run": {"S": run_id}},
            )
        except ClientError as error:
            if error.response["Error"]["Code"] != "ConditionalCheckFailedException":
                raise

    def get(self, table: str) -> dict:
        item = self.client.get_item(
            TableName=self.table_name, Key={"source_table": {"S": table}}
        ).get("Item", {})
        return {k: next(iter(v.values())) for k, v in item.items()}

    def forget(self, table: str) -> None:
        self.client.delete_item(TableName=self.table_name, Key={"source_table": {"S": table}})


def open_state(url: str, create: bool = False) -> WatermarkState:
    """Open ``file://path`` or ``dynamodb://table-name``.

    A DynamoDB table must already exist (Terraform creates it); ``create=True``
    makes it instead, for tests and throwaway setups.
    """
    parsed = urlparse(url)
    if parsed.scheme == "file":
        return LocalState(parsed.netloc + parsed.path)
    if parsed.scheme == "dynamodb":
        state = DynamoState(parsed.netloc)
        if create:
            state.create_table()
            state.client.get_waiter("table_exists").wait(TableName=parsed.netloc)
        else:
            state.check()
        return state
    raise ValueError(f"unsupported state URL {url!r}; use file://… or dynamodb://…")
