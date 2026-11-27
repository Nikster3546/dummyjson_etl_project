"""Создаёт корзины raw и staging в MinIO; ждёт, пока сервис станет доступен."""
import os
import time

import boto3

BUCKETS = ("raw", "staging")

s3 = boto3.client(
    "s3",
    endpoint_url=os.environ["MINIO_ENDPOINT"],
    aws_access_key_id=os.environ["MINIO_ROOT_USER"],
    aws_secret_access_key=os.environ["MINIO_ROOT_PASSWORD"],
)

for attempt in range(60):
    try:
        existing = {b["Name"] for b in s3.list_buckets()["Buckets"]}
        for name in BUCKETS:
            if name not in existing:
                s3.create_bucket(Bucket=name)
        print("Корзины готовы:", ", ".join(BUCKETS))
        break
    except Exception as exc:                      # MinIO ещё запускается
        print(f"Ожидание MinIO ({attempt + 1}): {exc}")
        time.sleep(2)
else:
    raise SystemExit("MinIO недоступен")
