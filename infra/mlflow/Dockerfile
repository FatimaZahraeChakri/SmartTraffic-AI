FROM python:3.11-slim

RUN pip install --no-cache-dir mlflow==2.19.0
RUN pip install --no-cache-dir SQLAlchemy==2.0.36
WORKDIR /mlflow
EXPOSE 5000
CMD ["mlflow", "server", "--host", "0.0.0.0", "--port", "5000", "--backend-store-uri", "sqlite:////mlflow/tracking.db", "--serve-artifacts", "--artifacts-destination", "/mlflow/artifacts"]
