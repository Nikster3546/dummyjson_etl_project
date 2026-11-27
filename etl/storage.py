"""Работа с озером данных MinIO через S3-совместимый интерфейс boto3."""
import io
import json

import boto3
import pandas as pd

from etl.config import env, get_config


def client():
    return boto3.client(
        "s3",
        endpoint_url=env("MINIO_ENDPOINT"),
        aws_access_key_id=env("MINIO_ROOT_USER"),
        aws_secret_access_key=env("MINIO_ROOT_PASSWORD"),
    )


def raw_key(source: str, entity: str, load_date: str, filename: str) -> str:
    return f"{source}/{entity}/load_date={load_date}/{filename}"


def put_bytes(bucket: str, key: str, data: bytes) -> None:
    client().put_object(Bucket=bucket, Key=key, Body=data)


def get_bytes(bucket: str, key: str) -> bytes:
    return client().get_object(Bucket=bucket, Key=key)["Body"].read()


def put_json(bucket: str, key: str, payload) -> None:
    put_bytes(bucket, key, json.dumps(payload, ensure_ascii=False, default=str).encode("utf-8"))


def get_json(bucket: str, key: str):
    return json.loads(get_bytes(bucket, key))


def put_parquet(df: pd.DataFrame, entity: str, load_date: str) -> str:
    bucket = get_config()["storage"]["staging_bucket"]
    key = f"{entity}/load_date={load_date}/{entity}.parquet"
    buf = io.BytesIO()
    df.to_parquet(buf, engine="pyarrow", compression="snappy", index=False)
    put_bytes(bucket, key, buf.getvalue())
    return key


def read_parquet(entity: str, load_date: str) -> pd.DataFrame:
    bucket = get_config()["storage"]["staging_bucket"]
    key = f"{entity}/load_date={load_date}/{entity}.parquet"
    return pd.read_parquet(io.BytesIO(get_bytes(bucket, key)), engine="pyarrow")


def read_all_parquet(entity: str) -> pd.DataFrame:
    """Читает все партиции сущности (нужно для курсов валют за историю)."""
    bucket = get_config()["storage"]["staging_bucket"]
    paginator = client().get_paginator("list_objects_v2")
    frames = []
    for page in paginator.paginate(Bucket=bucket, Prefix=f"{entity}/"):
        for obj in page.get("Contents", []):
            frames.append(pd.read_parquet(io.BytesIO(get_bytes(bucket, obj["Key"]))))
    return pd.concat(frames, ignore_index=True) if frames else pd.DataFrame()
