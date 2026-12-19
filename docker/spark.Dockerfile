FROM apache/spark:3.5.3-python3
USER root
RUN python3 -m pip install --no-cache-dir "numpy<2" "mlflow-skinny==2.16.2"