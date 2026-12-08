# Airflow Currency Exchange ETL Pipeline — Project Report

## 1. Repository Link
- **GitHub Repository**: https://github.com/sarahtauseef129/airflow-currency-etl

---

## 2. Project Overview & Architecture
This project implements a daily Apache Airflow ETL pipeline using **Astronomer Astro CLI (`1.48.0`, Astro Runtime `3.4-1`)** to extract daily currency exchange rates from the **Frankfurter API v2**, transform them into a standardized schema, and load them into **MongoDB (`mongo:7.0`)** with **Mongo Express (`mongo-express:1.0.2-20-alpine3.19`)** configured as a web-based administration service.

- **API Endpoint**: `https://api.frankfurter.dev/v2/rates?base=EUR&quotes=USD,GBP,JPY`
- **Orchestrator**: Apache Airflow (Astro Runtime `3.4-1`) — currently running locally at `http://localhost:16441`
- **Primary Database**: MongoDB (`currency_etl.daily_exchange_rates`) on port `27017`
- **Admin UI**: Mongo Express — currently running locally at `http://localhost:8081`

---

## 3. Docker Configuration, Metadata, Networking & Persistent Storage

### 3.1 `Dockerfile` (Image Meta Details)
Custom OCI and ETL project `LABEL`s are defined in `Dockerfile`:
- `org.opencontainers.image.title="airflow-currency-etl"`
- `org.opencontainers.image.description="Airflow ETL pipeline integrating daily Frankfurter currency exchange rates into MongoDB"`
- `org.opencontainers.image.authors="sarahtauseef129@gmail.com"`
- `org.opencontainers.image.version="1.0.0"`
- `com.etl.pipeline="frankfurter-to-mongodb"`
- `com.etl.networking="airflow,currency_etl_net"`
- `com.etl.storage="mongodb-persistent-volumes"`

### 3.2 `docker-compose.override.yml` (MongoDB, Mongo Express, Networking & Volumes)
- **MongoDB (`mongodb`)**: `mongo:7.0`, healthcheck via `mongosh`, port `27017:27017`, root credentials (`admin` / `adminpassword`), and service `labels`.
- **Mongo Express (`mongo-express`)**: `mongo-express:1.0.2-20-alpine3.19`, depends on healthy `mongodb`, exposed on `8081:8081`, connected via `mongodb://admin:adminpassword@mongodb:27017/`.
- **Docker Networking**:
  - Astro `airflow` bridge network (`airflow-currency-etl_3f8299_airflow`)
  - Dedicated `currency_etl_net` bridge network (`airflow-currency-etl_3f8299_currency_etl_net`) connecting `airflow_mongodb`, `airflow_mongo_express`, and `airflow-currency-etl_3f8299-scheduler-1`
- **Persistent Storage**:
  - `mongodb_data:/data/db` (`airflow-currency-etl_3f8299_mongodb_data`)
  - `mongodb_config:/data/configdb` (`airflow-currency-etl_3f8299_mongodb_config`)

![Dockerfile and Docker Compose Configuration](screenshots/01_dockerfile_and_compose.png)

---

## 4. ETL Pipeline (`dags/currency_exchange_etl_dag.py`)

The `currency_exchange_etl` DAG runs on a `@daily` schedule with three sequential `PythonOperator` tasks communicating exclusively via **Airflow Named XCom**:

1. **`extract_currency_exchange_rates`**
   - Fetches `https://api.frankfurter.dev/v2/rates?base=EUR&quotes=USD,GBP,JPY`.
   - Captures UTC `retrieved_at` timestamp (`%Y-%m-%dT%H:%M:%S`).
   - Pushes payload to Named XCom key **`raw_exchange_rates`**.

2. **`transform_exchange_rate_data`**
   - Pulls raw payload from Named XCom key **`raw_exchange_rates`**.
   - Maps each entry to:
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
   - Pushes transformed records to Named XCom key **`transformed_exchange_rates`**.

3. **`load_data_into_mongodb`**
   - Pulls transformed records from Named XCom key **`transformed_exchange_rates`**.
   - Ensures unique compound index `uniq_base_target_rate_date` on `(base_currency, target_currency, rate_date)`.
   - Upserts records idempotently into `currency_etl.daily_exchange_rates`.

![ETL DAG Code](screenshots/02_etl_dag_code.png)

---

## 5. Verification & Outputs

### 5.1 Pytest Suite & Docker Infrastructure
- `astro dev pytest`: **6 passed in 7.39s** (`tests/dags/test_currency_etl.py` + `tests/dags/test_dag_example.py`).
- All containers (`api-server`, `scheduler`, `dag-processor`, `triggerer`, `postgres`, `mongodb`, `mongo-express`), custom bridge network, persistent volumes, and Docker image labels verified.

![Pytest and Docker Infrastructure Output](screenshots/03_pytest_and_docker_infra.png)

### 5.2 Airflow DAG Runs, Named XComs & MongoDB Output
- Both `scheduled__2026-12-08T00:00:00+00:00` and `manual__2026-12-08T07:06:21.639791+00:00` runs completed with state **`success`**.
- Verified Named XCom entries (`raw_exchange_rates` and `transformed_exchange_rates`) in Airflow `XComModel`.
- Verified all 3 transformed documents (`EUR -> GBP`, `EUR -> JPY`, `EUR -> USD`) stored in MongoDB (`currency_etl.daily_exchange_rates`).

![Airflow Runs, Named XComs, and MongoDB Output](screenshots/04_named_xcom_and_mongodb_output.png)

### 5.3 Live Web UI Access (Optional Browser Captures)
While all pipeline runs, Named XComs, and MongoDB records above are verified directly from the running containers, if you also want browser UI screenshots for submission:
- **Airflow UI** (`http://localhost:16441`): Open DAG `currency_exchange_etl` -> Grid/Graph & XCom views.
- **Mongo Express UI** (`http://localhost:8081`): Open `currency_etl` -> `daily_exchange_rates`.
