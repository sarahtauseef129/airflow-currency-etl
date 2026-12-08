FROM astrocrpublic.azurecr.io/runtime:3.4-1

LABEL org.opencontainers.image.title="airflow-currency-etl" \
      org.opencontainers.image.description="Airflow ETL pipeline integrating daily Frankfurter currency exchange rates into MongoDB" \
      org.opencontainers.image.authors="sarahtauseef129@gmail.com" \
      org.opencontainers.image.version="1.0.0" \
      com.etl.pipeline="frankfurter-to-mongodb" \
      com.etl.networking="airflow,currency_etl_net" \
      com.etl.storage="mongodb-persistent-volumes"
