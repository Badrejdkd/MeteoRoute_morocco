"""Accès à MinIO (API S3) pour les collecteurs Python.

Spark n'utilise pas ce module : il passe par S3A (configuré dans spark-defaults.conf).
Les identifiants viennent de AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY
(compte lecture/écriture `lakehouse-rw` créé par minio-init).
"""

from __future__ import annotations

import hashlib
import json
from functools import lru_cache
from pathlib import Path
from typing import Iterator

from common import settings


@lru_cache(maxsize=4)
def _client(endpoint: str):
    import boto3
    from botocore.config import Config

    return boto3.client(
        "s3",
        endpoint_url=endpoint,
        region_name="us-east-1",
        config=Config(
            s3={"addressing_style": "path"},
            retries={"max_attempts": 5, "mode": "standard"},
            connect_timeout=10,
            read_timeout=120,
        ),
    )


def client():
    return _client(settings.s3_endpoint())


def sha256_bytes(data: bytes) -> str:
    return hashlib.sha256(data).hexdigest()


def sha256_file(path: str | Path, chunk_size: int = 4 * 1024 * 1024) -> str:
    digest = hashlib.sha256()
    with open(path, "rb") as handle:
        for chunk in iter(lambda: handle.read(chunk_size), b""):
            digest.update(chunk)
    return digest.hexdigest()


def put_bytes(key: str, data: bytes, content_type: str = "application/octet-stream",
              metadata: dict[str, str] | None = None, bucket: str | None = None) -> str:
    """Écrit un objet et renvoie son empreinte SHA-256."""
    digest = sha256_bytes(data)
    meta = {"sha256": digest, **(metadata or {})}
    client().put_object(
        Bucket=bucket or settings.bronze_bucket(),
        Key=key,
        Body=data,
        ContentType=content_type,
        Metadata={k: str(v) for k, v in meta.items()},
    )
    return digest


def put_json(key: str, obj, bucket: str | None = None) -> str:
    data = json.dumps(obj, ensure_ascii=False, indent=2, default=str).encode("utf-8")
    return put_bytes(key, data, "application/json", bucket=bucket)


def put_jsonl(key: str, records: list[dict], bucket: str | None = None) -> str:
    data = "\n".join(json.dumps(r, ensure_ascii=False, default=str) for r in records)
    return put_bytes(key, (data + "\n").encode("utf-8"), "application/x-ndjson", bucket=bucket)


def upload_file(key: str, path: str | Path, content_type: str = "application/octet-stream",
                metadata: dict[str, str] | None = None, bucket: str | None = None) -> None:
    """Envoi multipart (gros fichiers OSM)."""
    client().upload_file(
        str(path),
        bucket or settings.bronze_bucket(),
        key,
        ExtraArgs={
            "ContentType": content_type,
            "Metadata": {k: str(v) for k, v in (metadata or {}).items()},
        },
    )


def exists(key: str, bucket: str | None = None) -> bool:
    from botocore.exceptions import ClientError

    try:
        client().head_object(Bucket=bucket or settings.bronze_bucket(), Key=key)
        return True
    except ClientError as exc:
        if exc.response.get("Error", {}).get("Code") in {"404", "NoSuchKey", "NotFound"}:
            return False
        raise


def get_bytes(key: str, bucket: str | None = None) -> bytes:
    response = client().get_object(Bucket=bucket or settings.bronze_bucket(), Key=key)
    return response["Body"].read()


def get_json(key: str, bucket: str | None = None):
    return json.loads(get_bytes(key, bucket).decode("utf-8"))


def list_keys(prefix: str, bucket: str | None = None) -> Iterator[str]:
    paginator = client().get_paginator("list_objects_v2")
    for page in paginator.paginate(Bucket=bucket or settings.bronze_bucket(), Prefix=prefix):
        for item in page.get("Contents", []):
            yield item["Key"]


def check_bucket(bucket: str | None = None) -> None:
    """Échoue tôt, avec un message clair, si MinIO ou le bucket est inaccessible."""
    from botocore.exceptions import BotoCoreError, ClientError

    name = bucket or settings.bronze_bucket()
    try:
        client().head_bucket(Bucket=name)
    except (BotoCoreError, ClientError) as exc:
        raise RuntimeError(
            f"Bucket '{name}' inaccessible sur {settings.s3_endpoint()} : {exc}. "
            "MinIO est-il démarré et minio-init terminé ? Les variables "
            "AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY sont-elles définies ?"
        ) from exc
