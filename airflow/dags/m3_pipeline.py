
from datetime import datetime, timedelta
from airflow import DAG
from airflow.operators.bash import BashOperator
from airflow.operators.empty import EmptyOperator
from airflow.utils.trigger_rule import TriggerRule

DEFAULT_S3_BUCKET = "Modulo3_LautaroMilanca"

default_args = {
    "owner": "Lautaro",
    "depends_on_past": False,
    "retries": 2,
    "retry_delay": timedelta(minutes=5),
}

with DAG(
    dag_id="m3_pipeline",
    description="M3: Ingesta (Airbyte) + PySpark (Silver/Gold) + Publicación + Notifs",
    default_args=default_args,
    schedule="0 2 * * *",  
    start_date=datetime(2025, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["m3","airflow","spark","s3"],
) as dag:

    start = EmptyOperator(task_id="start")

    # ========== Ingesta (Airbyte) ==========
    ingest_api_weather = BashOperator(
        task_id="ingest_api_weather",
        bash_command=(
            "echo '[Airbyte] Trigger WeatherAPI → S3 Raw' && sleep 5"
        )
    )

    ingest_pg_public = BashOperator(
        task_id="ingest_pg_public",
        bash_command="echo '[Airbyte] Trigger PostgreSQL público → S3 Raw' && sleep 5"
    )

    # ========== Transformación (PySpark) ==========
    spark_silver_gold = BashOperator(
        task_id="spark_silver_gold",
        bash_command="cd /opt/airflow && bash spark/submit.sh",
        env={"S3_BUCKET": DEFAULT_S3_BUCKET},
    )

    # ========== Publicación/Verificación Gold (placeholder) ==========
    publish_gold = BashOperator(
        task_id="publish_gold",
        bash_command="echo 'Validando particiones Gold y publicando datasets...' && sleep 3"
    )

    # ========== Notificaciones ==========
    notify_success = BashOperator(
        task_id="notify_success",
        bash_command="echo 'DAG OK: m3_pipeline' ",
        trigger_rule=TriggerRule.ALL_SUCCESS,
    )

    notify_failure = BashOperator(
        task_id="notify_failure",
        bash_command="echo 'DAG FAIL: m3_pipeline' ",
        trigger_rule=TriggerRule.ONE_FAILED,
    )

    end = EmptyOperator(task_id="end")

    # Dependencias
    start >> [ingest_api_weather, ingest_pg_public] >> spark_silver_gold >> publish_gold
    publish_gold >> [notify_success, notify_failure] >> end
