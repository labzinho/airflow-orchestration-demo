"""
Verificador dos desafios do laboratório airflow-orchestration-demo.

Uso (no terminal do code-server):
  curl -sS https://raw.githubusercontent.com/labzinho/airflow-orchestration-demo/main/scripts/desafio.py | python3 - <N>

Cada desafio é verificado em duas frentes: o código (o DAG carrega, tem as tasks e as
configurações pedidas) e o comportamento (o verificador executa o DAG e confere o resultado).
Alguns desafios disparam execuções e reprocessamentos de propósito: é assim que se prova
que um pipeline é idempotente ou que falha do jeito certo.
"""
import csv
import glob
import gzip
import json
import os
import subprocess
import sys
import time
import urllib.request
from collections import defaultdict
from datetime import date, timedelta

HOME = os.path.expanduser("~")
PROJETO = f"{HOME}/project"
DAGS = f"{PROJETO}/dags"
API = "http://localhost:8081/api/v2"
DADOS = "/opt/lab-dados/pedidos"

VERDE, VERMELHO, AMARELO, NEGRITO, FIM = "\033[0;32m", "\033[0;31m", "\033[1;33m", "\033[1m", "\033[0m"
falhas = 0


def secao(titulo):
    print(f"\n{NEGRITO}{titulo}{FIM}", flush=True)


def ok(msg):
    print(f"  {VERDE}✓{FIM} {msg}", flush=True)


def falha(msg, dica=None):
    global falhas
    falhas += 1
    print(f"  {VERMELHO}✗{FIM} {msg}", flush=True)
    if dica:
        print(f"    {AMARELO}dica:{FIM} {dica}", flush=True)


def info(msg):
    print(f"  · {msg}", flush=True)


def checar(condicao, msg_ok, msg_falha, dica=None):
    if condicao:
        ok(msg_ok)
    else:
        falha(msg_falha, dica)
    return condicao


# ----------------------------------------------------------------------------- utilitários

def sh(comando, timeout=600):
    """Roda um comando no bash e devolve (codigo, saida)."""
    try:
        p = subprocess.run(["bash", "-c", comando], capture_output=True, text=True, timeout=timeout)
        return p.returncode, p.stdout + p.stderr
    except subprocess.TimeoutExpired:
        return 124, f"tempo esgotado ({timeout} s)"


def psql(sql):
    """Consulta o banco ecommerce e devolve as linhas como listas de texto."""
    codigo, saida = sh(f"psql -d ecommerce -At -F '|' -c {json.dumps(sql)}")
    if codigo != 0:
        return None
    return [linha.split("|") for linha in saida.strip().splitlines() if linha]


def api(caminho, metodo="GET", corpo=None):
    dados = json.dumps(corpo).encode() if corpo is not None else None
    req = urllib.request.Request(f"{API}{caminho}", data=dados, method=metodo,
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=30) as resp:
        return json.loads(resp.read() or b"{}")


def carregar_dag(dag_id):
    """Carrega ~/project/dags/<dag_id>.py com o DagBag e devolve o DAG (ou None)."""
    arquivo = f"{DAGS}/{dag_id}.py"
    if not checar(os.path.exists(arquivo), f"{arquivo} existe", f"{arquivo} não encontrado",
                  f"o arquivo do DAG deve se chamar {dag_id}.py, na pasta ~/project/dags"):
        return None
    import warnings
    warnings.simplefilter("ignore")
    # o DagBag escreve o próprio log direto nos descritores 1 e 2: silencia durante o parsing
    sys.stdout.flush(), sys.stderr.flush()
    salvos = os.dup(1), os.dup(2)
    nulo = os.open(os.devnull, os.O_WRONLY)
    os.dup2(nulo, 1), os.dup2(nulo, 2)
    try:
        from airflow.dag_processing.dagbag import DagBag
        bag = DagBag(dag_folder=arquivo, safe_mode=False)
    finally:
        sys.stdout.flush(), sys.stderr.flush()
        os.dup2(salvos[0], 1), os.dup2(salvos[1], 2)
        os.close(nulo)
    if bag.import_errors:
        erro = list(bag.import_errors.values())[0].strip().splitlines()[-1]
        falha(f"o arquivo tem erro de importação: {erro}",
              f"rode 'airflow dags list-import-errors' para ver o erro completo")
        return None
    dag = bag.dags.get(dag_id)
    checar(dag is not None, f"DAG {dag_id} carregado sem erros",
           f"o arquivo carrega, mas não define o DAG {dag_id}",
           f"o dag_id vem do nome da função decorada com @dag; chame a função na última linha")
    return dag


def esperar_dag_registrado(dag_id, timeout=120):
    """Espera o DAG Processor registrar o DAG (ou a versão nova dele)."""
    sh(f"aguardar-dag {dag_id} >/dev/null 2>&1", timeout=timeout)


def runs(dag_id):
    return api(f"/dags/{dag_id}/dagRuns?order_by=-run_after&limit=50")["dag_runs"]


def esperar_runs(dag_id, depois_de=None, timeout=600, quantidade=1):
    """Espera ao menos `quantidade` execuções (criadas depois de `depois_de`) terminarem."""
    limite = time.time() + timeout
    while time.time() < limite:
        lista = [r for r in runs(dag_id) if depois_de is None or r["run_after"] > depois_de]
        if len(lista) >= quantidade and all(r["state"] in ("success", "failed") for r in lista):
            return lista
        time.sleep(5)
    return None


def task_instances(dag_id, run_id):
    tis = api(f"/dags/{dag_id}/dagRuns/{run_id}/taskInstances?limit=100")["task_instances"]
    return {(t["task_id"], t["map_index"]): t for t in tis}


def agora_api():
    """Instante atual no formato do run_after da API (UTC, ISO)."""
    return time.strftime("%Y-%m-%dT%H:%M:%S", time.gmtime())


def pedidos_do_mes(ano_mes):
    with gzip.open(f"{DADOS}/pedidos-{ano_mes}.csv.gz", "rt") as f:
        return list(csv.DictReader(f, delimiter=";"))


def unpause(dag_id):
    sh(f"airflow dags unpause {dag_id} >/dev/null 2>&1", timeout=120)


# ----------------------------------------------------------------------------- desafio 1

def desafio_1():
    secao("Código")
    dag = carregar_dag("desafio_1")
    if not dag:
        return
    checar(type(dag.timetable).__name__ == "NullTimetable",
           "sem agenda (schedule=None)", "o DAG tem agenda", "use schedule=None: ele só roda quando disparado")
    ids = sorted(dag.task_ids)
    contagens = [t for t in ids if t.startswith("contar_pedidos")]
    checar(len(contagens) == 2, "duas tasks contar_pedidos (a mesma função chamada duas vezes)",
           f"esperava 2 tasks contar_pedidos, encontrei {len(contagens)}: {ids}",
           "chame a task duas vezes, uma por mês; o Airflow cria contar_pedidos e contar_pedidos__1")
    if "comparar" in dag.task_dict:
        checar(sorted(dag.task_dict["comparar"].upstream_task_ids) == sorted(contagens),
               "comparar recebe as duas contagens (fan-in por XCom)",
               "comparar não depende das duas contagens",
               "passe o retorno das duas chamadas de contar_pedidos como argumentos de comparar")
    else:
        falha("task comparar não encontrada", "a função que compara os meses deve se chamar comparar")

    secao("Execução (airflow dags test)")
    codigo, saida = sh("airflow dags test desafio_1 2>&1", timeout=300)
    esperado = "[desafio_1] 2024-01 -> 2024-02: 1400 -> 1600 pedidos (+14.3%)"
    checar("state=success" in saida, "o DAG run terminou em success", "o DAG run não terminou em success",
           "rode 'airflow dags test desafio_1' e leia o erro no log")
    checar(esperado in saida, f"comparar imprimiu: {esperado}",
           "a linha impressa por comparar não é a esperada",
           f"o formato é: {esperado}  (variação com f\"{{v:+.1f}}%\")")


# ----------------------------------------------------------------------------- desafio 2

def esperado_produtos(ano_mes):
    agg = defaultdict(lambda: [0, 0, 0.0])
    for p in pedidos_do_mes(ano_mes):
        a = agg[p["PRODUTO"]]
        a[0] += 1
        a[1] += int(p["QUANTIDADE"])
        a[2] += float(p["VALOR_UNITARIO"]) * int(p["QUANTIDADE"])
    return {prod: (n, u, round(v, 2)) for prod, (n, u, v) in agg.items()}


def conferir_vendas_produto(ano_mes, esperado, rotulo):
    linhas = psql(f"SELECT produto, pedidos, unidades, faturamento FROM vendas_produto WHERE ano_mes = '{ano_mes}'")
    if linhas is None:
        falha("não consegui consultar vendas_produto", "confira se a tabela existe no banco ecommerce")
        return
    obtido = {p: (int(n), int(u), round(float(v), 2)) for p, n, u, v in linhas}
    if obtido == esperado:
        ok(f"{rotulo}: {len(obtido)} produtos em {ano_mes}, totais corretos")
    elif len(linhas) > len(esperado):
        falha(f"{rotulo}: {len(linhas)} linhas para {len(esperado)} produtos (duplicadas?)",
              "a carga precisa ser idempotente: DELETE do mês + INSERT, na mesma transação")
    else:
        dif = sorted(p for p in set(esperado) | set(obtido) if esperado.get(p) != obtido.get(p))
        falha(f"{rotulo}: valores diferentes do esperado em {len(dif)} produto(s), ex.: {dif[:3]}",
              "pedidos = linhas do produto; unidades = soma de QUANTIDADE; "
              "faturamento = soma de VALOR_UNITARIO * QUANTIDADE, arredondada a 2 casas")


def desafio_2():
    secao("Banco e job")
    colunas = psql("SELECT column_name FROM information_schema.columns WHERE table_name = 'vendas_produto'")
    colunas = {c[0] for c in colunas or []}
    checar({"ano_mes", "produto", "pedidos", "unidades", "faturamento"} <= colunas,
           "tabela vendas_produto com as colunas pedidas", "tabela vendas_produto ausente ou incompleta",
           "crie a tabela com o CREATE TABLE do enunciado")
    checar(os.path.exists(f"{PROJETO}/jobs/produtos_mensais.py"), "job ~/project/jobs/produtos_mensais.py existe",
           "job ~/project/jobs/produtos_mensais.py não encontrado")

    secao("Código")
    dag = carregar_dag("desafio_2")
    if not dag:
        return
    checar(type(dag.timetable).__name__ == "CronDataIntervalTimetable",
           "agenda mensal por intervalo de dados (CronDataIntervalTimetable)",
           f"agenda: {type(dag.timetable).__name__}",
           "como no pedidos_mensal: cada execução processa o mês do seu data interval")
    for t in ("extrair", "transformar", "carregar"):
        checar(t in dag.task_dict, f"task {t}", f"task {t} não encontrada")
    tr = dag.task_dict.get("transformar")
    if tr is not None:
        checar(type(tr).__name__ == "SparkSubmitOperator", "transformar é um SparkSubmitOperator",
               f"transformar é um {type(tr).__name__}")
        checar(tr.pool == "spark", "transformar usa o Pool spark", f"transformar usa o Pool {tr.pool}",
               "pool='spark' limita o cluster a um job por vez (seção 4.c)")
        args = " ".join(map(str, getattr(tr, "application_args", None) or getattr(tr, "_application_args", None) or []))
        checar("{{" in args, "o mês chega ao job por template", "o mês está fixo nos argumentos do job",
               "use um template Jinja, como o ANO_MES do pedidos_mensal")

    esperado = esperado_produtos("2024-03")
    secao("Execução de março de 2024 (airflow dags test desafio_2 2024-04-01)")
    for rodada in ("1ª execução", "2ª execução (reprocessamento)"):
        codigo, saida = sh("airflow dags test desafio_2 2024-04-01 2>&1", timeout=600)
        dica = ("rode 'airflow dags test desafio_2 2024-04-01' e leia o log da task que falhou" if rodada.startswith("1")
                else "a 1ª execução passou e a 2ª não: chave duplicada? A carga precisa apagar o mês antes de inserir")
        if not checar("state=success" in saida, f"{rodada}: DAG run em success", f"{rodada}: o DAG run falhou", dica):
            return
        conferir_vendas_produto("2024-03", esperado, rodada)


# ----------------------------------------------------------------------------- desafio 3

def esperado_dias(inicio, fim):
    pedidos = pedidos_do_mes(f"{inicio:%Y-%m}")
    esperado = {}
    d = inicio
    while d <= fim:
        doDia = [p for p in pedidos if p["DATA_CRIACAO"].startswith(d.isoformat())]
        esperado[d.isoformat()] = (len(doDia), round(sum(float(p["VALOR_UNITARIO"]) * int(p["QUANTIDADE"]) for p in doDia), 2))
        d += timedelta(days=1)
    return esperado


def conferir_vendas_dia(esperado, rotulo):
    linhas = psql("SELECT dia, pedidos, faturamento FROM vendas_dia ORDER BY dia")
    if linhas is None:
        falha("não consegui consultar vendas_dia", "confira se a tabela existe no banco ecommerce")
        return False
    dias = [l[0] for l in linhas]
    repetidos = sorted({d for d in dias if dias.count(d) > 1})
    fora = sorted(set(dias) - set(esperado))
    faltando = sorted(set(esperado) - set(dias))
    errados = [d for d, n, v in linhas if d in esperado and (int(n), round(float(v), 2)) != esperado[d]]
    if not (repetidos or fora or faltando or errados):
        ok(f"{rotulo}: 7 dias (2024-03-01 a 2024-03-07), um registro por dia, totais corretos")
        return True
    if repetidos:
        falha(f"{rotulo}: dias repetidos {repetidos}", "reprocessar um dia não pode duplicar: DELETE do dia + INSERT")
    if fora:
        falha(f"{rotulo}: dias fora do período pedido {fora[:5]}",
              "confira qual dia cada execução processa e o período do backfill (apague as linhas a mais)")
    if faltando:
        falha(f"{rotulo}: dias faltando {faltando}", "processe de 1 a 7 de março de 2024 com airflow backfill create")
    if errados:
        falha(f"{rotulo}: totais errados em {errados[:3]}",
              "o dia processado deve ser o do intervalo da execução, não o de datetime.now()")
    return False


def desafio_3():
    secao("Código")
    dag = carregar_dag("desafio_3")
    if not dag:
        return
    import ast
    with open(f"{DAGS}/desafio_3.py") as f:
        arvore = ast.parse(f.read())
    relogio = sorted({n.func.attr for n in ast.walk(arvore) if isinstance(n, ast.Call)
                      and isinstance(n.func, ast.Attribute) and n.func.attr in ("now", "today", "utcnow")})
    checar(not relogio, "o dia não vem do relógio (now/today)", f"o código ainda chama {', '.join(relogio)}()",
           "o dia processado vem do intervalo da execução (data_interval_start ou logical_date)")

    secao("Resultado do backfill")
    esperado = esperado_dias(date(2024, 3, 1), date(2024, 3, 7))
    if not conferir_vendas_dia(esperado, "vendas_dia"):
        return

    secao("Reprocessamento (o verificador limpa e reexecuta todo o período)")
    unpause("desafio_3")
    inicio = agora_api()
    sh("airflow tasks clear desafio_3 --start-date 2024-03-01 --end-date 2024-03-08 --yes >/dev/null 2>&1", timeout=120)
    info("execuções limpas; aguardando o Airflow reprocessar...")
    time.sleep(5)
    feitos = esperar_runs("desafio_3", timeout=600, quantidade=7)
    if not checar(feitos is not None and all(r["state"] == "success" for r in feitos),
                  "reprocessamento terminou em success", "o reprocessamento não terminou em success",
                  "veja as execuções com 'airflow dags list-runs desafio_3'"):
        return
    reexecutadas = [t for r in feitos for t in task_instances("desafio_3", r["dag_run_id"]).values()
                    if (t.get("end_date") or "") >= inicio]
    checar(len(reexecutadas) >= 7, f"{len(reexecutadas)} task instances reexecutadas depois da limpeza",
           f"só {len(reexecutadas)} task instances reexecutaram", "o período limpo deve cobrir as 7 execuções")
    conferir_vendas_dia(esperado, "depois do reprocessamento")


# ----------------------------------------------------------------------------- desafio 4

PARCEIRO = f"{PROJETO}/datalake/parceiro"


def disparar(dag_id):
    antes = agora_api()
    api(f"/dags/{dag_id}/dagRuns", "POST", {"logical_date": None})
    time.sleep(2)
    return [r for r in runs(dag_id) if r["run_after"] >= antes][-1]["dag_run_id"]


def estado_task(dag_id, run_id, task_id):
    return task_instances(dag_id, run_id).get((task_id, -1), {})


def esperar_estado(dag_id, run_id, task_id, estados, timeout=120):
    limite = time.time() + timeout
    while time.time() < limite:
        if estado_task(dag_id, run_id, task_id).get("state") in estados:
            return True
        time.sleep(3)
    return False


def esperar_run(dag_id, run_id, timeout=600):
    limite = time.time() + timeout
    while time.time() < limite:
        r = api(f"/dags/{dag_id}/dagRuns/{run_id}")
        if r["state"] in ("success", "failed"):
            return r["state"]
        time.sleep(5)
    return None


def desafio_4():
    secao("Código")
    dag = carregar_dag("desafio_4")
    if not dag:
        return
    sensor = dag.task_dict.get("esperar_arquivo")
    if checar(sensor is not None, "task esperar_arquivo", "task esperar_arquivo não encontrada"):
        checar(type(sensor).__name__ == "FileSensor" and getattr(sensor, "deferrable", False),
               "esperar_arquivo é um FileSensor deferrable", "esperar_arquivo não é um FileSensor deferrable",
               "deferrable=True faz a espera acontecer no Triggerer (seção 9)")
    carga = dag.task_dict.get("carregar_frete")
    if checar(carga is not None, "task carregar_frete", "task carregar_frete não encontrada"):
        checar(carga.retries >= 2 and carga.retry_exponential_backoff,
               f"carregar_frete com {carga.retries} retries e backoff exponencial",
               f"carregar_frete com retries={carga.retries}, backoff exponencial={carga.retry_exponential_backoff}",
               "a API falha nas duas primeiras tentativas: retries >= 2 e retry_exponential_backoff=True")
    checar("arquivar" in dag.task_dict and dag.task_dict["arquivar"].trigger_rule == "all_done",
           "arquivar com trigger_rule all_done", "arquivar ausente ou sem trigger_rule all_done")
    checar(bool(dag.on_failure_callback), "callback de falha no nível do DAG", "o DAG não tem on_failure_callback",
           "o alerta é do DAG run: on_failure_callback no @dag")

    unpause("desafio_4")
    esperar_dag_registrado("desafio_4")
    os.makedirs(PARCEIRO, exist_ok=True)
    for a in glob.glob(f"{PARCEIRO}/frete-*.csv"):
        os.remove(a)

    secao("Cenário 1: o arquivo chega e a API falha duas vezes")
    run1 = disparar("desafio_4")
    if not checar(esperar_estado("desafio_4", run1, "esperar_arquivo", ("deferred",)),
                  "sem arquivo, o sensor fica em deferred", "o sensor não chegou a deferred",
                  "a pasta ~/project/datalake/parceiro deve estar vazia antes do teste"):
        return
    with open(f"{PARCEIRO}/frete-2024-03.csv", "w") as f:
        f.write("UF;FRETE\nSP;12.5\nRJ;14.0\nMG;13.2\n")
    info("frete-2024-03.csv gravado com 3 linhas; aguardando o DAG run...")
    estado = esperar_run("desafio_4", run1)
    checar(estado == "success", "DAG run em success", f"DAG run terminou em {estado}")
    ti = estado_task("desafio_4", run1, "carregar_frete")
    checar(ti.get("state") == "success" and ti.get("try_number") == 3,
           "carregar_frete passou na 3ª tentativa", f"carregar_frete: {ti.get('state')} na tentativa {ti.get('try_number')}",
           "use a função consultar_api_frete do enunciado, depois de ler o arquivo")
    checar(not glob.glob(f"{PARCEIRO}/frete-*.csv"), "o arquivo foi arquivado", "o arquivo continua na pasta de chegada",
           "arquivar move o arquivo para ~/project/datalake/parceiro/processados")

    secao("Cenário 2: o arquivo chega vazio")
    alertas = f"{PROJETO}/alertas.log"
    linhas_antes = open(alertas).read().count("desafio_4") if os.path.exists(alertas) else 0
    run2 = disparar("desafio_4")
    esperar_estado("desafio_4", run2, "esperar_arquivo", ("deferred",))
    with open(f"{PARCEIRO}/frete-2024-04.csv", "w") as f:
        f.write("UF;FRETE\n")
    info("frete-2024-04.csv gravado só com o cabeçalho; aguardando o DAG run...")
    estado = esperar_run("desafio_4", run2)
    checar(estado == "failed", "DAG run em failed", f"DAG run terminou em {estado}",
           "com arquivar em all_done, o DAG run termina em success; reveja a seção 8.b (a task vigia)")
    ti = estado_task("desafio_4", run2, "carregar_frete")
    checar(ti.get("state") == "failed" and ti.get("try_number") == 1,
           "carregar_frete falhou sem novas tentativas", f"carregar_frete: {ti.get('state')} na tentativa {ti.get('try_number')}",
           "arquivo vazio é falha definitiva: AirflowFailException não gasta retries")
    linhas_depois = open(alertas).read().count("desafio_4") if os.path.exists(alertas) else 0
    checar(linhas_depois > linhas_antes, "alerta registrado em ~/project/alertas.log", "nenhum alerta novo do desafio_4",
           "o on_failure_callback do DAG só é chamado quando o DAG run falha: resolva o item acima primeiro"
           if estado == "success" else "on_failure_callback do DAG grava uma linha com 'desafio_4'")
    checar(estado_task("desafio_4", run2, "arquivar").get("state") == "success",
           "arquivar rodou mesmo com a falha", "arquivar não rodou")


# ----------------------------------------------------------------------------- desafio 5

def asset_id(nome):
    assets = api(f"/assets?name_pattern={nome}")["assets"]
    return next((a["id"] for a in assets if a["name"] == nome), None)


def emitir_vendas_uf(ano_mes):
    """Emite um evento do Asset ecommerce.vendas_uf, como faria a task carregar do pedidos_mensal."""
    antes = agora_api()
    api("/assets/events", "POST", {"asset_id": asset_id("ecommerce.vendas_uf"), "extra": {"ano_mes": ano_mes}})
    return antes


def desafio_5():
    secao("Código")
    dag = carregar_dag("desafio_5")
    if not dag:
        return
    checar(type(dag.timetable).__name__ == "AssetTriggeredTimetable",
           "agendado pelo Asset ecommerce.vendas_uf", f"agenda: {type(dag.timetable).__name__}",
           "schedule=[Asset('ecommerce.vendas_uf')]")
    for t in ("ufs_em_destaque", "ha_destaques", "publicar_destaque", "sem_destaques", "consolidar"):
        checar(t in dag.task_dict, f"task {t}", f"task {t} não encontrada")
    if "consolidar" in dag.task_dict:
        c = dag.task_dict["consolidar"]
        checar(any(getattr(o, "name", "") == "ecommerce.destaques_uf" for o in c.outlets),
               "consolidar atualiza o Asset ecommerce.destaques_uf", "consolidar não tem o outlet ecommerce.destaques_uf")
    codigo, limite = sh("airflow variables get limite_destaque_uf 2>/dev/null")
    limite = limite.strip()
    if not checar(codigo == 0 and limite.replace(".", "").isdigit(), f"Variable limite_destaque_uf = {limite}",
                  "Variable limite_destaque_uf não encontrada", "airflow variables set limite_destaque_uf 250000"):
        return
    if not psql("SELECT 1 FROM vendas_uf WHERE ano_mes = '2024-11' LIMIT 1"):
        falha("vendas_uf não tem novembro de 2024", "faça a seção 10.d antes deste desafio")
        return

    unpause("desafio_5")
    esperar_dag_registrado("desafio_5")
    esperadas = [l[0] for l in psql(f"SELECT uf FROM vendas_uf WHERE ano_mes = '2024-11' AND faturamento >= {limite} ORDER BY uf")]

    secao(f"Cenário 1: novembro de 2024 com o limite de R$ {limite}")
    antes = emitir_vendas_uf("2024-11")
    info("evento de ecommerce.vendas_uf emitido (ano_mes=2024-11); aguardando o desafio_5...")
    feitos = esperar_runs("desafio_5", depois_de=antes, timeout=300)
    if not checar(feitos and feitos[0]["state"] == "success", "o evento disparou o desafio_5, em success",
                  "o desafio_5 não rodou em success depois do evento"):
        return
    tis = task_instances("desafio_5", feitos[0]["dag_run_id"])
    mapeadas = [k for k in tis if k[0] == "publicar_destaque" and k[1] >= 0]
    checar(len(mapeadas) == len(esperadas), f"publicar_destaque mapeada em {len(esperadas)} task instances ({', '.join(esperadas)})",
           f"publicar_destaque com {len(mapeadas)} instâncias; esperava {len(esperadas)}",
           "publicar_destaque.expand(item=...) sobre a lista de UFs com faturamento >= limite")
    arquivos = sorted(os.path.basename(a)[:-4] for a in glob.glob(f"{PROJETO}/relatorios/destaques/2024-11/*.txt"))
    checar(set(esperadas) <= set(arquivos), "um arquivo por UF em ~/project/relatorios/destaques/2024-11",
           f"arquivos encontrados: {arquivos}")
    checar(tis.get(("sem_destaques", -1), {}).get("state") == "skipped", "sem_destaques ficou skipped",
           "sem_destaques não ficou skipped", "o branch escolhe um caminho; o outro fica skipped")
    conferir_consolidar(feitos[0]["dag_run_id"], tis, len(esperadas))

    secao("Cenário 2: o mesmo mês com um limite que nenhuma UF atinge")
    sh("airflow variables set limite_destaque_uf 1000000000 >/dev/null 2>&1")
    try:
        antes = emitir_vendas_uf("2024-11")
        info("limite temporário de R$ 1 bilhão; evento emitido; aguardando o desafio_5...")
        feitos = esperar_runs("desafio_5", depois_de=antes, timeout=300)
    finally:
        sh(f"airflow variables set limite_destaque_uf {limite} >/dev/null 2>&1")
        info(f"limite_destaque_uf restaurado para {limite}")
    if not checar(feitos and feitos[0]["state"] == "success", "desafio_5 em success",
                  "o desafio_5 não terminou em success",
                  "depois de um branch, consolidar precisa de trigger_rule='none_failed_min_one_success'"):
        return
    tis = task_instances("desafio_5", feitos[0]["dag_run_id"])
    checar(tis.get(("sem_destaques", -1), {}).get("state") == "success", "sem_destaques rodou", "sem_destaques não rodou")
    conferir_consolidar(feitos[0]["dag_run_id"], tis, 0)


def conferir_consolidar(run_id, tis, ufs):
    """A junção depois do branch roda nos dois caminhos e publica o Asset com o extra pedido."""
    if not checar(tis.get(("consolidar", -1), {}).get("state") == "success", "consolidar rodou",
                  f"consolidar ficou {tis.get(('consolidar', -1), {}).get('state')}",
                  "depois de um branch, a junção precisa de trigger_rule='none_failed_min_one_success'"):
        return
    aid = asset_id("ecommerce.destaques_uf")
    eventos = api(f"/assets/events?asset_id={aid}&order_by=-timestamp&limit=20")["asset_events"] if aid else []
    extra = next((e.get("extra") or {} for e in eventos if e.get("source_run_id") == run_id), None)
    checar(extra is not None and extra.get("ano_mes") == "2024-11" and extra.get("ufs") == ufs,
           f"ecommerce.destaques_uf atualizado por esta execução, extra {{ano_mes: 2024-11, ufs: {ufs}}}",
           f"evento de ecommerce.destaques_uf desta execução: extra={extra}",
           "outlet_events[DESTAQUES_UF].extra = {'ano_mes': ..., 'ufs': len(destaques)}")


# ----------------------------------------------------------------------------- desafio 6

# Os dias anteriores ao dia zero tem sempre os mesmos numeros (o gerador usa uma semente por dia):
# o relatorio do dia zero - 2 tem estes totais para qualquer aluno, em qualquer data.
VALOR_D2 = "117970.00"


def runs_da_particao(dag_id, chave):
    return [r for r in runs(dag_id) if r.get("partition_key") == chave]


def desafio_6():
    secao("Fontes")
    codigo, status = sh("gerador status 2>&1", timeout=60)
    linha_zero = next((l for l in status.splitlines() if l.startswith("Dia zero:")), None)
    if not checar(codigo == 0 and linha_zero, "gerador respondendo em fontes:8090", "não consegui falar com o gerador",
                  "a instância de fontes está ligada? Rode 'configurar-fontes <IP-PRIVADO-DAS-FONTES>' (seção 12.b)"):
        return
    zero = date.fromisoformat(linha_zero.split()[2])
    d2 = (zero - timedelta(days=2)).isoformat()
    linha_d2 = next((l.split() for l in status.splitlines() if l.startswith(d2)), None)
    recusados = int(linha_d2[3]) if linha_d2 else None
    info(f"dia zero {zero}; D-2 = {d2}, com {recusados} pagamentos recusados legítimos na origem")

    secao(f"As três fontes da partição {d2}")
    for dag_id, fonte in (("ingestao_clientes", "clientes (full)"), ("ingestao_pagamentos", "pagamentos (delta)"),
                          ("pedidos_estado", "pedidos (CDC, fechamento do dia)")):
        estados = [r["state"] for r in runs_da_particao(dag_id, d2)]
        checar("success" in estados, f"{fonte}: {dag_id} com a partição {d2} em success",
               f"{fonte}: {dag_id} sem execução da partição {d2} em success (encontrei {estados or 'nenhuma'})",
               "'dags clear --partition-key' só refaz execuções que existem; para criar a de um dia que nunca rodou, "
               "use 'airflow backfill create'. Se ele criou 0 execuções, lembre que as datas são instantes "
               "(meia-noite, no fuso do DAG) e compare com o horário de cada ingestão")

    secao("O relatório")
    estados = [r["state"] for r in runs_da_particao("relatorio_recusados", d2)]
    if not checar("success" in estados, f"relatorio_recusados da partição {d2} em success",
                  f"relatorio_recusados sem execução da partição {d2} em success (encontrei {estados or 'nenhuma'})",
                  "o relatório não se dispara à mão: ele roda quando as três fontes publicam a mesma partição"):
        return
    linhas = psql(f"SELECT count(*), coalesce(sum(valor_total), 0) FROM recusados_d1 WHERE dia = '{d2}'")
    n, total = (int(linhas[0][0]), linhas[0][1]) if linhas else (0, "0")
    checar(n == recusados and total == VALOR_D2,
           f"recusados_d1 de {d2}: {n} pedidos, R$ {total}",
           f"recusados_d1 de {d2}: {n} pedidos, R$ {total} (esperava {recusados} pedidos, R$ {VALOR_D2})",
           "as três ingestões precisam ter rodado para a mesma partição antes do relatório")
    csv_d2 = f"{PROJETO}/relatorios/recusados-{d2}.csv"
    if checar(os.path.exists(csv_d2), f"{csv_d2} gravado", f"{csv_d2} não encontrado"):
        with open(csv_d2) as f:
            linhas_csv = sum(1 for _ in f) - 1
        checar(linhas_csv == recusados, f"o CSV tem os {linhas_csv} pedidos", f"o CSV tem {linhas_csv} linhas de dados")


# ----------------------------------------------------------------------------- principal

DESAFIOS = {"1": desafio_1, "2": desafio_2, "3": desafio_3, "4": desafio_4, "5": desafio_5, "6": desafio_6}

if __name__ == "__main__":
    if len(sys.argv) < 2 or sys.argv[1] not in DESAFIOS:
        print(f"Uso: ... | python3 - <N>   (N = {', '.join(DESAFIOS)})")
        sys.exit(2)
    n = sys.argv[1]
    print(f"{NEGRITO}Verificando o desafio {n}{FIM}")
    try:
        DESAFIOS[n]()
    except Exception as e:                      # o verificador nunca termina com um traceback cru
        falha(f"erro inesperado no verificador: {type(e).__name__}: {e}",
              "confira se o ambiente está de pé (scripts/check.sh)")
    print()
    if falhas == 0:
        print(f"{VERDE}{NEGRITO}Desafio {n} concluído!{FIM}")
    else:
        print(f"{VERMELHO}{NEGRITO}{falhas} verificação(ões) falharam.{FIM} Corrija e rode o verificador de novo.")
    sys.exit(1 if falhas else 0)
