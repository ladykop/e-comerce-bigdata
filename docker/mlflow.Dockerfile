FROM python:3.11-slim
RUN pip install --no-cache-dir --default-timeout=100 --retries 10 "mlflow==2.16.2" "sqlalchemy==2.0.35" boto3