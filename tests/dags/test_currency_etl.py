"""Unit tests for the currency_exchange_etl DAG and task logic."""

from __future__ import annotations

from unittest.mock import MagicMock, patch

from dags.currency_exchange_etl_dag import (
    RAW_RATES_XCOM_KEY,
    TRANSFORMED_RATES_XCOM_KEY,
    extract_currency_exchange_rates,
    load_data_into_mongodb,
    transform_exchange_rate_data,
)


def test_extract_pushes_named_xcom():
    sample_api_response = [
        {"date": "2026-12-08", "base": "EUR", "quote": "GBP", "rate": 0.83476},
        {"date": "2026-12-08", "base": "EUR", "quote": "JPY", "rate": 174.25},
        {"date": "2026-12-08", "base": "EUR", "quote": "USD", "rate": 1.0842},
    ]

    mock_response = MagicMock()
    mock_response.json.return_value = sample_api_response
    mock_response.raise_for_status.return_value = None

    mock_ti = MagicMock()

    with patch("dags.currency_exchange_etl_dag.requests.get", return_value=mock_response) as mock_get:
        extract_currency_exchange_rates(ti=mock_ti)

    mock_get.assert_called_once()
    mock_ti.xcom_push.assert_called_once()
    call_kwargs = mock_ti.xcom_push.call_args.kwargs
    assert call_kwargs["key"] == RAW_RATES_XCOM_KEY
    assert call_kwargs["value"]["rates"] == sample_api_response
    assert "retrieved_at" in call_kwargs["value"]


def test_transform_normalizes_schema_and_pushes_named_xcom():
    raw_payload = {
        "rates": [
            {"date": "2026-11-04", "base": "EUR", "quote": "USD", "rate": 1.15},
            {"date": "2026-11-04", "base": "EUR", "quote": "GBP", "rate": 0.84},
        ],
        "retrieved_at": "2026-11-05T07:15:00",
    }

    mock_ti = MagicMock()
    mock_ti.xcom_pull.return_value = raw_payload

    transform_exchange_rate_data(ti=mock_ti)

    mock_ti.xcom_pull.assert_called_once_with(
        task_ids="extract_currency_exchange_rates",
        key=RAW_RATES_XCOM_KEY,
    )
    mock_ti.xcom_push.assert_called_once()
    call_kwargs = mock_ti.xcom_push.call_args.kwargs
    assert call_kwargs["key"] == TRANSFORMED_RATES_XCOM_KEY
    assert call_kwargs["value"] == [
        {
            "base_currency": "EUR",
            "target_currency": "GBP",
            "exchange_rate": 0.84,
            "rate_date": "2026-11-04",
            "source": "Frankfurter API",
            "retrieved_at": "2026-11-05T07:15:00",
        },
        {
            "base_currency": "EUR",
            "target_currency": "USD",
            "exchange_rate": 1.15,
            "rate_date": "2026-11-04",
            "source": "Frankfurter API",
            "retrieved_at": "2026-11-05T07:15:00",
        },
    ]


def test_load_pulls_named_xcom_and_upserts_mongodb():
    transformed_records = [
        {
            "base_currency": "EUR",
            "target_currency": "USD",
            "exchange_rate": 1.15,
            "rate_date": "2026-11-04",
            "source": "Frankfurter API",
            "retrieved_at": "2026-11-05T07:15:00",
        }
    ]

    mock_ti = MagicMock()
    mock_ti.xcom_pull.return_value = transformed_records

    mock_collection = MagicMock()
    mock_collection.replace_one.return_value = MagicMock(upserted_id="abc123", modified_count=0)
    mock_collection.count_documents.return_value = 1

    mock_client = MagicMock()
    mock_client.__getitem__.return_value.__getitem__.return_value = mock_collection

    with patch("dags.currency_exchange_etl_dag.MongoClient", return_value=mock_client):
        load_data_into_mongodb(ti=mock_ti)

    mock_ti.xcom_pull.assert_called_once_with(
        task_ids="transform_exchange_rate_data",
        key=TRANSFORMED_RATES_XCOM_KEY,
    )
    mock_collection.create_index.assert_called_once()
    mock_collection.replace_one.assert_called_once()
    mock_client.close.assert_called_once()
