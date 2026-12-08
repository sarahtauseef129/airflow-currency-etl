# Airflow Currency Exchange ETL Pipeline (Astro CLI + MongoDB + Mongo Express)

An Apache Airflow ETL pipeline built with **Astronomer Astro CLI** that extracts daily currency exchange rates from the **Frankfurter API v2**, transforms them into a standardized schema using **Airflow Named XCom**, and loads them into **MongoDB** with **Mongo Express** for web-based database administration.

## Architecture Overview

- **Orchestrator**: Apache Airflow (Astro Runtime `3.4-1`) managed via Astro CLI
- **Data Source**: Frankfurter API (`https://api.frankfurter.dev/v2/rates?base=EUR&quotes=USD,GBP,JPY`)
- **Primary Database**: MongoDB (`mongo:7.0`) with persistent Docker volumes (`mongodb_data`, `mongodb_config`)
- **Database Admin UI**: Mongo Express (`mongo-express:1.0.2-20-alpine3.19`) exposed at `http://localhost:8081`
- **Docker Networking**: Shared `airflow` network + dedicated `currency_etl_net` bridge network

## ETL DAG Tasks (`currency_exchange_etl`)

1. **`extract_currency_exchange_rates`**
   - Calls `https://api.frankfurter.dev/v2/rates?base=EUR&quotes=USD,GBP,JPY`
   - Pushes payload + UTC `retrieved_at` timestamp to Named XCom key `raw_exchange_rates`
2. **`transform_exchange_rate_data`**
   - Pulls from Named XCom key `raw_exchange_rates`
   - Normalizes each rate record to:
     ```json
     {
       "base_currency": "EUR",
       "target_currency": "USD",
       "exchange_rate": 1.15,
       "rate_date": "2026-11-04",
       "source": "Frankfurter API",
       "retrieved_at": "2026-11-05T07:15:00"
     }
     ```
   - Pushes normalized records to Named XCom key `transformed_exchange_rates`
3. **`load_data_into_mongodb`**
   - Pulls from Named XCom key `transformed_exchange_rates`
   - Ensures a unique compound index on `(base_currency, target_currency, rate_date)`
   - Upserts records into MongoDB (`currency_etl.daily_exchange_rates`)

## Running Locally

```bash
# Start Airflow, MongoDB, and Mongo Express
astro dev start

# Run DAG tests
astro dev pytest
```

### Service URLs
- **Airflow UI**: `http://localhost:8080`
- **Mongo Express UI**: `http://localhost:8081`
- **MongoDB**: `mongodb://admin:adminpassword@localhost:27017/?authSource=admin`
