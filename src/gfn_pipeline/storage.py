"""Object storage: local disk for development, S3 on AWS. Keys are S3-style paths."""

from __future__ import annotations

import io
import os
from pathlib import Path
from typing import Protocol

import pyarrow as pa
import pyarrow.parquet as pq

from gfn_pipeline.config import Settings


class Storage(Protocol):
    def write_bytes(self, key: str, data: bytes) -> str: ...

    def read_bytes(self, key: str) -> bytes: ...


class LocalStorage:
    def __init__(self, root: Path) -> None:
        self._root = Path(root)

    def write_bytes(self, key: str, data: bytes) -> str:
        path = self._root / key
        path.parent.mkdir(parents=True, exist_ok=True)
        tmp = path.with_suffix(path.suffix + ".tmp")
        tmp.write_bytes(data)
        os.replace(tmp, path)
        return key

    def read_bytes(self, key: str) -> bytes:
        return (self._root / key).read_bytes()


class S3Storage:
    def __init__(self, bucket: str, client: object | None = None) -> None:
        if client is None:
            import boto3

            client = boto3.client("s3")
        self._bucket = bucket
        self._client = client

    def write_bytes(self, key: str, data: bytes) -> str:
        self._client.put_object(Bucket=self._bucket, Key=key, Body=data)
        return key

    def read_bytes(self, key: str) -> bytes:
        return self._client.get_object(Bucket=self._bucket, Key=key)["Body"].read()


def get_storage(settings: Settings) -> Storage:
    if settings.env == "aws":
        return S3Storage(settings.s3_bucket)
    return LocalStorage(settings.local_data_dir)


def table_to_parquet(table: pa.Table) -> bytes:
    buffer = io.BytesIO()
    pq.write_table(table, buffer)
    return buffer.getvalue()


def parquet_to_table(data: bytes) -> pa.Table:
    return pq.read_table(io.BytesIO(data))
