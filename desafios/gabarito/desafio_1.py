"""Gabarito do Desafio 1: a mesma task chamada duas vezes e um fan-in por XCom."""
import gzip
from datetime import datetime

from airflow.sdk import dag, task


@dag(schedule=None, start_date=datetime(2024, 1, 1), catchup=False, tags=["desafio"])
def desafio_1():

    @task
    def contar_pedidos(ano_mes: str):
        with gzip.open(f"/opt/lab-dados/pedidos/pedidos-{ano_mes}.csv.gz", "rt") as f:
            pedidos = sum(1 for _ in f) - 1            # menos o cabecalho
        return {"ano_mes": ano_mes, "pedidos": pedidos}

    @task
    def comparar(antes: dict, depois: dict):
        variacao = (depois["pedidos"] / antes["pedidos"] - 1) * 100
        print(f"[desafio_1] {antes['ano_mes']} -> {depois['ano_mes']}: "
              f"{antes['pedidos']} -> {depois['pedidos']} pedidos ({variacao:+.1f}%)")

    # cada chamada cria uma task: contar_pedidos e contar_pedidos__1
    comparar(contar_pedidos("2024-01"), contar_pedidos("2024-02"))


desafio_1()
