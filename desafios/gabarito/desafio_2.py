"""Gabarito do Desafio 2: ranking mensal de produtos (extrair -> Spark -> PostgreSQL)."""
from datetime import datetime, timedelta

import pyarrow.parquet as pq

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import dag, task
from airflow.timetables.interval import CronDataIntervalTimetable

DATALAKE = "/home/barbosa/project/datalake"
ANO_MES = "{{ data_interval_start.strftime('%Y-%m') }}"


@dag(
    schedule=CronDataIntervalTimetable("0 0 1 * *", timezone="UTC"),
    start_date=datetime(2024, 1, 1),
    end_date=datetime(2026, 1, 31),
    catchup=False,
    max_active_runs=2,
    default_args={"retries": 1, "retry_delay": timedelta(seconds=30)},
    tags=["desafio"],
)
def desafio_2():

    extrair = BashOperator(
        task_id="extrair",
        bash_command=(
            f"mkdir -p {DATALAKE}/raw/pedidos/ano_mes={ANO_MES} && "
            f"cp /opt/lab-dados/pedidos/pedidos-{ANO_MES}.csv.gz {DATALAKE}/raw/pedidos/ano_mes={ANO_MES}/"
        ),
    )

    transformar = SparkSubmitOperator(
        task_id="transformar",
        conn_id="spark_default",
        application="/home/barbosa/project/jobs/produtos_mensais.py",
        application_args=[ANO_MES],
        name="produtos_mensais",
        pool="spark",
    )

    @task
    def carregar(data_interval_start=None):
        ano_mes = data_interval_start.strftime("%Y-%m")
        linhas = pq.read_table(f"{DATALAKE}/curated/vendas_produto/ano_mes={ano_mes}").to_pylist()
        hook = PostgresHook(postgres_conn_id="postgres_ecommerce")
        with hook.get_conn() as conn, conn.cursor() as cur:     # DELETE + INSERT: idempotente e atomico
            cur.execute("DELETE FROM vendas_produto WHERE ano_mes = %s", (ano_mes,))
            cur.executemany(
                "INSERT INTO vendas_produto (ano_mes, produto, pedidos, unidades, faturamento) VALUES (%s, %s, %s, %s, %s)",
                [(ano_mes, l["produto"], l["pedidos"], l["unidades"], l["faturamento"]) for l in linhas],
            )
        print(f"{ano_mes}: {len(linhas)} produtos carregados")

    extrair >> transformar >> carregar()


desafio_2()
