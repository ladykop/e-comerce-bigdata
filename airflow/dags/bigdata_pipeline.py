from datetime import datetime

from airflow import DAG
from airflow.operators.bash import BashOperator


def spark_job(job: str) -> str:
    """Appelle le lanceur Spark ; la tâche échoue si le job échoue."""
    return (
        'out=$(mktemp); '
        f'code=$(curl -sS --max-time 3600 -o "$out" -w "%{{http_code}}" -X POST http://spark:8000/run/{job}); '
        'cat "$out"; test "$code" = "200"'
    )


def task(task_id, job):
    return BashOperator(task_id=task_id, bash_command=spark_job(job))


with DAG(
    "bigdata_pipeline",
    start_date=datetime(2026, 1, 1),
    schedule=None,            # déclenchement manuel (ou "@daily" en production)
    catchup=False,
    max_active_tasks=1,       # un job Spark à la fois : évite de saturer la mémoire
    max_active_runs=1,
    tags=["bigdata"],
) as dag:
    # --- Voie historique (CDC) ---
    check_debezium = BashOperator(
        task_id="check_debezium",
        bash_command="curl -sf http://connect:8083/connectors/olist-connector/status | grep -q RUNNING",
    )
    bronze_cdc = task("bronze_cdc", "bronze_cdc_batch.py")
    silver_staging = task("silver_staging", "silver_cdc.py")
    quality_gate = BashOperator(
        task_id="quality_gate",
        bash_command=("cd /opt && PYTHONIOENCODING=utf-8 S3_ENDPOINT=http://minio:9000 "
                      "/home/airflow/gxenv/bin/python quality/validate_silver.py silver_staging"),
    )
    promote_silver = task("promote_silver", "promote_silver.py")

    # --- Voie temps réel (speed) ---
    bronze_orders = task("bronze_orders_once", "bronze_orders_once.py")
    silver_orders = task("silver_orders_stream", "silver_orders_stream.py")

    # --- Référentiel ---
    ref_category = task("ref_category", "ref_category.py")

    # --- Gold ---
    gold_weekly = task("gold_weekly", "gold_sales_weekly.py")
    gold_speed = task("gold_speed", "gold_sales_speed.py")
    gold_serving = task("gold_serving", "gold_serving.py")
    gold_cube = task("gold_cube", "gold_cube.py")

    # --- Machine Learning ---
    ml_features = task("ml_features", "ml_features.py")
    ml_experiments = task("ml_experiments", "ml_experiments.py")
    export_restitution = task("export_restitution", "export_restitution.py")
    build_catalog = task("build_catalog", "build_catalog.py")
    export_restitution >> build_catalog
    [gold_serving, gold_cube, ml_experiments] >> export_restitution

    check_debezium >> bronze_cdc >> silver_staging >> quality_gate >> promote_silver
    bronze_orders >> silver_orders
    [promote_silver, ref_category] >> gold_weekly
    silver_orders >> gold_speed
    [gold_weekly, gold_speed] >> gold_serving
    [promote_silver, ref_category] >> gold_cube
    gold_weekly >> ml_features >> ml_experiments