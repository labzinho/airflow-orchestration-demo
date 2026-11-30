"""Gabarito do Desafio 5: destaques por UF a cada atualizacao do Asset ecommerce.vendas_uf."""
import os
from datetime import datetime

from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import Asset, Variable, dag, task

VENDAS_UF = Asset("ecommerce.vendas_uf")
DESTAQUES_UF = Asset("ecommerce.destaques_uf")
DESTAQUES = "/home/barbosa/project/relatorios/destaques"


@dag(schedule=[VENDAS_UF], start_date=datetime(2024, 1, 1), catchup=False, tags=["desafio"])
def desafio_5():

    @task
    def mes_carregado(triggering_asset_events=None):
        return triggering_asset_events[VENDAS_UF][-1].extra["ano_mes"]

    @task
    def ufs_em_destaque(ano_mes: str):
        limite = float(Variable.get("limite_destaque_uf"))
        hook = PostgresHook(postgres_conn_id="postgres_ecommerce")
        linhas = hook.get_records(
            "SELECT uf, faturamento FROM vendas_uf WHERE ano_mes = %s AND faturamento >= %s ORDER BY uf",
            parameters=(ano_mes, limite))
        return [{"ano_mes": ano_mes, "uf": uf, "faturamento": float(fat)} for uf, fat in linhas]

    @task.branch
    def ha_destaques(destaques: list):
        return "publicar_destaque" if destaques else "sem_destaques"

    @task
    def publicar_destaque(item: dict):
        os.makedirs(f"{DESTAQUES}/{item['ano_mes']}", exist_ok=True)
        with open(f"{DESTAQUES}/{item['ano_mes']}/{item['uf']}.txt", "w") as f:
            f.write(f"{item['uf']} em {item['ano_mes']}: R$ {item['faturamento']:.2f}\n")

    @task
    def sem_destaques(ano_mes: str):
        print(f"[desafio_5] {ano_mes}: nenhuma UF acima do limite")

    # depois de um branch, a juncao precisa de uma trigger rule que aceite o caminho skipped
    @task(trigger_rule="none_failed_min_one_success", outlets=[DESTAQUES_UF])
    def consolidar(ano_mes: str, destaques: list, outlet_events=None):
        outlet_events[DESTAQUES_UF].extra = {"ano_mes": ano_mes, "ufs": len(destaques)}
        print(f"[desafio_5] {ano_mes}: {len(destaques)} UF(s) em destaque")

    mes = mes_carregado()
    destaques = ufs_em_destaque(mes)
    escolha = ha_destaques(destaques)
    publicados = publicar_destaque.expand(item=destaques)
    nenhum = sem_destaques(mes)
    escolha >> [publicados, nenhum]
    [publicados, nenhum] >> consolidar(mes, destaques)


desafio_5()
