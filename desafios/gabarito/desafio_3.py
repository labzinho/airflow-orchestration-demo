"""Gabarito do Desafio 3: o DAG diario corrigido (intervalo vindo do Airflow e carga idempotente)."""
import csv
import gzip
from datetime import datetime

from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, task
from airflow.timetables.interval import CronDataIntervalTimetable


@dag(
    # Correcao 1: um intervalo de dados por dia. Com "@daily" (CronTriggerTimetable no
    # Airflow 3) a execucao nao tem intervalo: so o instante em que foi disparada.
    schedule=CronDataIntervalTimetable("0 0 * * *", timezone="UTC"),
    start_date=datetime(2024, 3, 1),
    end_date=datetime(2024, 3, 31),
    catchup=False,
    tags=["desafio"],
)
def desafio_3():

    @task
    def carregar_dia(data_interval_start=None):
        # Correcao 2: o dia vem do intervalo da execucao, nunca de datetime.now()
        dia = data_interval_start.date()
        arquivo = f"/opt/lab-dados/pedidos/pedidos-{dia:%Y-%m}.csv.gz"
        pedidos, faturamento = 0, 0.0
        with gzip.open(arquivo, "rt") as f:
            for linha in csv.DictReader(f, delimiter=";"):
                if linha["DATA_CRIACAO"].startswith(dia.isoformat()):
                    pedidos += 1
                    faturamento += float(linha["VALOR_UNITARIO"]) * int(linha["QUANTIDADE"])

        hook = PostgresHook(postgres_conn_id="postgres_ecommerce")
        # Correcao 3: DELETE + INSERT na mesma transacao (reprocessar o dia nao duplica)
        with hook.get_conn() as conn, conn.cursor() as cur:
            cur.execute("DELETE FROM vendas_dia WHERE dia = %s", (dia,))
            cur.execute("INSERT INTO vendas_dia (dia, pedidos, faturamento) VALUES (%s, %s, %s)",
                        (dia, pedidos, round(faturamento, 2)))
        print(f"[desafio_3] {dia}: {pedidos} pedidos, R$ {faturamento:.2f}")

    carregar_dia()


desafio_3()
