FROM apache/airflow:2.10.3
RUN python -m venv /home/airflow/gxenv \
 && /home/airflow/gxenv/bin/pip install --no-cache-dir --default-timeout=100 --retries 10 great-expectations deltalake pyarrow