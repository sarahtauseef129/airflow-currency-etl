# Airflow Currency Exchange ETL Pipeline — Project Report

## 1. Repository Link
- **GitHub Repository**: https://github.com/sarahtauseef129/airflow-currency-etl

---

## 2. Project Overview & Architecture
This project implements a daily Apache Airflow ETL pipeline using **Astronomer Astro CLI (`1.48.0`, Astro Runtime `3.4-1`)** to extract daily currency exchange rates from the **Frankfurter API v2**, transform them into a standardized JSON schema, and load them into **MongoDB (`mongo:7.0`)** with **Mongo Express (`mongo-express:1.0.2-20-alpine3.19`)** configured as a web-based administration service.

- **API Endpoint**: `https://api.frankfurter.dev/v2/rates?base=EUR&quotes=USD,GBP,JPY`
- **Orchestrator**: Apache Airflow (Astro Runtime `3.4-1`) at `http://localhost:8080`
- **Primary Database**: MongoDB (`currency_etl.daily_exchange_rates`)
- **Admin UI**: Mongo Express at `http://localhost:8081`

---

## 3. Docker Configuration, Metadata, Networking & Persistent Storage

### 3.1 `Dockerfile` (Image Meta Details)
Custom OCI and project labels are defined in `Dockerfile`:
- `org.opencontainers.image.title="airflow-currency-etl"`
- `org.opencontainers.image.description="Airflow ETL pipeline integrating daily Frankfurter currency exchange rates into MongoDB"`
- `org.opencontainers.image.authors="sarahtauseef129@gmail.com"`
- `org.opencontainers.image.version="1.0.0"`
- `com.etl.pipeline="frankfurter-to-mongodb"`
- `com.etl.networking="airflow,currency_etl_net"`
- `com.etl.storage="mongodb-persistent-volumes"`

### 3.2 `docker-compose.override.yml` (MongoDB, Mongo Express, Networking & Volumes)
- **MongoDB (`mongodb`)**: Uses `mongo:7.0` with healthcheck, port `27017:27017`, root auth (`admin` / `adminpassword`), and service `labels`.
- **Mongo Express (`mongo-express`)**: Uses `mongo-express:1.0.2-20-alpine3.19`, depends on healthy `mongodb`, exposed at `8081:8081`, connected via `mongodb://admin:adminpassword@mongodb:27017/`.
- **Docker Networking**:
  - Astro's `airflow` bridge network (`airflow-currency-etl_3f8299_airflow`)
  - Dedicated `currency_etl_net` bridge network (`airflow-currency-etl_3f8299_currency_etl_net`) connecting `scheduler`, `mongodb`, and `mongo-express`
- **Persistent Storage**:
  - `mongodb_data:/data/db` (`airflow-currency-etl_3f8299_mongodb_data`)
  - `mongodb_config:/data/configdb` (`airflow-currency-etl_3f8299_mongodb_config`)

*(Insert screenshot of `Dockerfile` / `docker-compose.override.yml` and `docker ps` / `docker network inspect` / `docker volume inspect` here.)*

---

## 4. ETL Pipeline (`dags/currency_exchange_etl_dag.py`)

The DAG `currency_exchange_etl` runs on `@daily` schedule with three sequential tasks communicating via **Airflow Named XCom**:

1. **`extract_currency_exchange_rates`**
   - Calls `https://api.frankfurter.dev/v2/rates?base=EUR&quotes=USD,GBP,JPY`.
   - Captures UTC `retrieved_at` timestamp (`%Y-%m-%dT%H:%M:%S`).
   - Pushes payload to Named XCom key **`raw_exchange_rates`** (`ti.xcom_push(key="raw_exchange_rates", value=...)`).

2. **`transform_exchange_rate_data`**
   - Pulls raw payload from Named XCom key **`raw_exchange_rates`**.
   - Maps each entry to the required schema:
     ```json
     {
       "base_currency": "EUR",
       "target_currency": "USD",
       "exchange_rate": 1.0843,
       "rate_date": "2026-12-08",
       "source": "Frankfurter API",
       "retrieved_at": "2026-12-08T07:06:31"
     }
     ```
   - Pushes transformed list to Named XCom key **`transformed_exchange_rates`**.

3. **`load_data_into_mongodb`**
   - Pulls transformed records from Named XCom key **`transformed_exchange_rates`**.
   - Creates a unique compound index `uniq_base_target_rate_date` on `(base_currency, target_currency, rate_date)`.
   - Upserts all records into `currency_etl.daily_exchange_rates`.

*(Insert screenshot of `dags/currency_exchange_etl_dag.py` code here.)*

---

## 5. Verification & Outputs

### 5.1 Pytest Suite (`astro dev pytest`)
All 6 tests across `tests/dags/test_currency_etl.py` and `tests/dags/test_dag_example.py` passed (`6 passed in 7.39s`).

### 5.2 Airflow DAG Execution
- Scheduled run (`scheduled__2026-12-08T00:00:00+00:00`) -> `success`
- Manual run (`manual__2026-12-08T07:06:21.639791+00:00`) -> `success`

*(Insert screenshots of Airflow UI Grid/Graph view and XCom view showing `raw_exchange_rates` and `transformed_exchange_rates` here.)*

### 5.3 MongoDB Stored Documents (`currency_etl.daily_exchange_rates`)
Verified via `mongosh`:
```json
[
  {
    "_id": "ObjectId('6b17ac791788ed7eba13d537')",
    "source": "Frankfurter API",
    "rate_date": "2026-12-08",
    "retrieved_at": "2026-12-08T07:06:31",
    "base_currency": "EUR",
    "exchange_rate": 0.83488,
    "target_currency": "GBP"
  },
  {
    "_id": "ObjectId('6b17ac791788ed7eba13d539')",
    "source": "Frankfurter API",
    "rate_date": "2026-12-08",
    "retrieved_at": "2026-12-08T07:06:31",
    "base_currency": "EUR",
    "exchange_rate": 174.26,
    "target_currency": "JPY"
  },
  {
    "_id": "ObjectId('6b17ac791788ed7eba13d53b')",
    "source": "Frankfurter API",
    "rate_date": "2026-12-08",
    "retrieved_at": "2026-12-08T07:06:31",
    "base_currency": "EUR",
    "exchange_rate": 1.0843,
    "target_currency": "USD"
  }
]
```

*(Insert screenshot of Mongo Express UI at `http://localhost:8081` showing `currency_etl.daily_exchange_rates` here.)*
