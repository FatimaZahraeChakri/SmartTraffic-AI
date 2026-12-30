FROM apache/airflow:2.10.5-python3.11

USER root
RUN apt-get update && apt-get install -y --no-install-recommends default-jre-headless && rm -rf /var/lib/apt/lists/*
USER airflow
RUN pip install --no-cache-dir "apache-airflow==2.10.5" "pyspark==3.5.3" "delta-spark==3.2.1" "numpy==1.26.4" "pandas==2.1.4" "pyarrow==18.1.0" "great-expectations==1.3.8" "mlflow==2.19.0"
ENV PYTHONPATH=/app PYSPARK_PYTHON=python3 IVY_CACHE_DIR=/tmp/ivy_cache
RUN pip install --no-cache-dir psycopg2-binary==2.9.10
