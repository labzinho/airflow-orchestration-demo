"""Gabarito do Desafio 4: arquivo de parceiro com sensor deferrable, API instavel e arquivo invalido."""
import csv
import glob
import os
import shutil
from datetime import datetime, timedelta

from airflow.providers.standard.sensors.filesystem import FileSensor
from airflow.sdk import dag, task
from airflow.sdk.exceptions import AirflowFailException

PARCEIRO = "/home/barbosa/project/datalake/parceiro"
ALERTAS = "/home/barbosa/project/alertas.log"


def consultar_api_frete(ti):
    """API do parceiro (simulada, dada no enunciado): falha nas duas primeiras tentativas."""
    if ti.try_number < 3:
        raise ConnectionError(f"Tentativa {ti.try_number}: API de frete indisponivel")


def alertar(context):
    """Callback de falha do DAG: chamado quando o DAG run termina como failed."""
    with open(ALERTAS, "a") as f:
        f.write(f"[ALERTA] desafio_4 falhou: {context['dag_run'].run_id}\n")


@dag(
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    on_failure_callback=alertar,
    tags=["desafio"],
)
def desafio_4():

    esperar_arquivo = FileSensor(
        task_id="esperar_arquivo",
        filepath=f"{PARCEIRO}/frete-*.csv",
        poke_interval=10,
        timeout=600,
        deferrable=True,
    )

    @task(retries=3, retry_delay=timedelta(seconds=5), retry_exponential_backoff=True)
    def carregar_frete(ti=None):
        arquivo = sorted(glob.glob(f"{PARCEIRO}/frete-*.csv"))[0]
        with open(arquivo) as f:
            linhas = list(csv.DictReader(f, delimiter=";"))
        if not linhas:
            # falha definitiva: tentar de novo nao muda o arquivo
            raise AirflowFailException(f"{os.path.basename(arquivo)} sem linhas de dados")
        consultar_api_frete(ti)                       # falha transitoria: resolvida com retries
        print(f"[desafio_4] {os.path.basename(arquivo)}: {len(linhas)} linhas")

    @task(trigger_rule="all_done")
    def arquivar():
        os.makedirs(f"{PARCEIRO}/processados", exist_ok=True)
        for arquivo in glob.glob(f"{PARCEIRO}/frete-*.csv"):
            shutil.move(arquivo, f"{PARCEIRO}/processados/{os.path.basename(arquivo)}")

    @task(trigger_rule="one_failed", retries=0)
    def vigia():
        # sem esta folha, o DAG run terminaria em success (arquivar sempre roda) e o alerta nao sairia
        raise RuntimeError("carregar_frete falhou: o DAG run precisa terminar como failed")

    carga = carregar_frete()
    esperar_arquivo >> carga >> [arquivar(), vigia()]


desafio_4()
