"""
Daily Currency Exchange Rate ETL Pipeline.

Extracts daily currency exchange rates from the Frankfurter API v2,
transforms them into a standardized schema, and loads them into MongoDB.
Inter-task communication uses Airflow Named XCom keys.
"""

from __future__ import annotations

import logging
import os
from datetime import datetime, timedelta, timezone
from typing import Any

import requests
from airflow.providers.standard.operators.python import PythonOperator
from airflow.sdk import DAG
from pendulum import datetime as pendulum_datetime
from pymongo import ASCENDING, MongoClient

logger = logging.getLogger(__name__)

FRANKFURTER_API_URL = "https://api.frankfurter.dev/v2/rates"
RAW_RATES_XCOM_KEY = "raw_exchange_rates"
TRANSFORMED_RATES_XCOM_KEY = "transformed_exchange_rates"


def extract_currency_exchange_rates(**context: Any) -> None:
    """Fetch daily currency exchange rates from Frankfurter API and push to Named XCom."""
    base_currency = os.getenv("FRANKFURTER_BASE_CURRENCY", "EUR")
    quote_currencies = os.getenv("FRANKFURTER_QUOTE_CURRENCIES", "USD,GBP,JPY")

    logger.info(
        "Requesting Frankfurter API rates for base=%s, quotes=%s",
        base_currency,
        quote_currencies,
    )
    response = requests.get(
        FRANKFURTER_API_URL,
        params={"base": base_currency, "quotes": quote_currencies},
        timeout=30,
    )
    response.raise_for_status()

    raw_rates = response.json()
    if not isinstance(raw_rates, list) or not raw_rates:
        raise ValueError(f"Unexpected Frankfurter API response payload: {raw_rates!r}")

    retrieved_at = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%S")
    xcom_payload = {
        "rates": raw_rates,
        "retrieved_at": retrieved_at,
    }

    ti = context["ti"]
    ti.xcom_push(key=RAW_RATES_XCOM_KEY, value=xcom_payload)
    logger.info(
        "Pushed %d raw exchange rate records to Named XCom key '%s' (retrieved_at=%s).",
        len(raw_rates),
        RAW_RATES_XCOM_KEY,
        retrieved_at,
    )


def transform_exchange_rate_data(**context: Any) -> None:
    """Pull raw rates via Named XCom, normalize fields, and push transformed records."""
    ti = context["ti"]
    payload = ti.xcom_pull(
        task_ids="extract_currency_exchange_rates",
        key=RAW_RATES_XCOM_KEY,
    )

    if not payload or not isinstance(payload, dict) or not payload.get("rates"):
        raise ValueError(
            f"No raw exchange rate payload found in XCom key '{RAW_RATES_XCOM_KEY}'."
        )

    retrieved_at = payload["retrieved_at"]
    transformed_records: list[dict[str, Any]] = []

    for item in payload["rates"]:
        transformed_records.append(
            {
                "base_currency": str(item["base"]),
                "target_currency": str(item["quote"]),
                "exchange_rate": float(item["rate"]),
                "rate_date": str(item["date"]),
                "source": "Frankfurter API",
                "retrieved_at": retrieved_at,
            }
        )

    transformed_records.sort(key=lambda record: record["target_currency"])

    ti.xcom_push(key=TRANSFORMED_RATES_XCOM_KEY, value=transformed_records)
    logger.info(
        "Transformed %d records and pushed to Named XCom key '%s': %s",
        len(transformed_records),
        TRANSFORMED_RATES_XCOM_KEY,
        transformed_records,
    )


def load_data_into_mongodb(**context: Any) -> None:
    """Pull transformed exchange rates via Named XCom and upsert them into MongoDB."""
    ti = context["ti"]
    records = ti.xcom_pull(
        task_ids="transform_exchange_rate_data",
        key=TRANSFORMED_RATES_XCOM_KEY,
    )

    if not records or not isinstance(records, list):
        raise ValueError(
            f"No transformed records found in XCom key '{TRANSFORMED_RATES_XCOM_KEY}'."
        )

    mongo_uri = os.getenv(
        "MONGO_URI",
        "mongodb://admin:adminpassword@mongodb:27017/?authSource=admin",
    )
    mongo_db_name = os.getenv("MONGO_DB", "currency_etl")
    mongo_collection_name = os.getenv("MONGO_COLLECTION", "daily_exchange_rates")

    client = MongoClient(mongo_uri, serverSelectionTimeoutMS=10000)
    try:
        client.admin.command("ping")
        collection = client[mongo_db_name][mongo_collection_name]

        collection.create_index(
            [
                ("base_currency", ASCENDING),
                ("target_currency", ASCENDING),
                ("rate_date", ASCENDING),
            ],
            unique=True,
            name="uniq_base_target_rate_date",
        )

        upserted_count = 0
        modified_count = 0
        for record in records:
            result = collection.replace_one(
                {
                    "base_currency": record["base_currency"],
                    "target_currency": record["target_currency"],
                    "rate_date": record["rate_date"],
                },
                record,
                upsert=True,
            )
            if result.upserted_id is not None:
                upserted_count += 1
            elif result.modified_count:
                modified_count += 1

        total_docs = collection.count_documents({})
        logger.info(
            "MongoDB load complete (%s.%s): processed=%d, inserted=%d, updated=%d, total_docs=%d",
            mongo_db_name,
            mongo_collection_name,
            len(records),
            upserted_count,
            modified_count,
            total_docs,
        )
    finally:
        client.close()


with DAG(
    dag_id="currency_exchange_etl",
    description="Daily ETL pipeline integrating Frankfurter currency exchange rates into MongoDB",
    start_date=pendulum_datetime(2026, 11, 1, tz="UTC"),
    schedule="@daily",
    catchup=False,
    default_args={
        "owner": "airflow",
        "depends_on_past": False,
        "retries": 2,
        "retry_delay": timedelta(minutes=2),
    },
    tags=["etl", "currency", "frankfurter", "mongodb"],
) as dag:
    extract_task = PythonOperator(
        task_id="extract_currency_exchange_rates",
        python_callable=extract_currency_exchange_rates,
        do_xcom_push=False,
    )

    transform_task = PythonOperator(
        task_id="transform_exchange_rate_data",
        python_callable=transform_exchange_rate_data,
        do_xcom_push=False,
    )

    load_task = PythonOperator(
        task_id="load_data_into_mongodb",
        python_callable=load_data_into_mongodb,
        do_xcom_push=False,
    )

    extract_task >> transform_task >> load_task
