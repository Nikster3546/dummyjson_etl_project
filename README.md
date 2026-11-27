# ETL-конвейер DummyJSON Store

1. `cp .env.example .env` и задайте пароли.
2. `docker compose up -d`
3. Наполнить OLTP-базу заказами: `docker compose run --rm order-generator`
4. Airflow: http://localhost:8080, DAG `shop_etl`; MinIO: :9001; Metabase: :3000; Grafana: :3001.

Код проверялся только на уровне синтаксиса и юнит-проверки функций трансформации
(tests/test_transform_smoke.py, запуск: PYTHONPATH=. PIPELINE_CONFIG=config/pipeline.yaml python tests/test_transform_smoke.py).
Полный прогон на Docker не выполнялся.
