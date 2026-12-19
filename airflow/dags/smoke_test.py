from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator


def spark_job(job: str) -> str:
    """Appelle le lanceur Spark, affiche sa réponse, et échoue si le code n'est pas 200."""
    return (
        'out=$(mktemp); '
        f'code=$(curl -sS --max-time 3600 -o "$out" -w "%{{http_code}}" -X POST http://spark:8000/run/{job}); '
        'cat "$out"; test "$code" = "200"'
    )


with DAG("smoke_test", start_date=datetime(2026, 1, 1), schedule=None, catchup=False,
         tags=["test"]) as dag:
    check_bronze = BashOperator(task_id="check_bronze", bash_command=spark_job("check_bronze.py"))
    check_silver = BashOperator(task_id="check_silver", bash_command=spark_job("check_silver.py"))
    check_bronze >> check_silver