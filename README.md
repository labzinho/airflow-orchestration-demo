# Orquestração de Pipelines de Dados com Apache Airflow 3

Author: Prof. Barbosa<br>
Github: [infobarbosa](https://github.com/infobarbosa)

Nos laboratórios de Spark, você processou os arquivos de pedidos rodando um job de cada vez, à mão. Em produção ninguém faz isso: o arquivo de cada mês precisa ser processado **todo mês, na ordem certa, com novas tentativas quando algo falha, sem duplicar dados ao reprocessar e com um histórico de tudo o que rodou**. Esse é o trabalho de um **orquestrador**, e o Apache Airflow é o orquestrador mais usado em engenharia de dados.

Neste laboratório você constrói, passo a passo, o pipeline mensal de pedidos de um e-commerce: o Airflow extrai o arquivo do mês, submete um job **PySpark** a um cluster Spark, carrega o resultado no **PostgreSQL** e, quando a tabela é atualizada, dispara automaticamente um segundo pipeline de relatórios.

Os comandos são copy-paste no terminal do laboratório, na ordem em que aparecem.

---

## O que você vai saber fazer ao final

- Explicar o que um orquestrador resolve e que o `cron` não resolve: dependências, novas tentativas, histórico, reprocessamento e visibilidade.
- Identificar os componentes do Airflow 3 (API Server, Scheduler, DAG Processor, Triggerer, executor e banco de metadados) e o papel de cada um numa execução.
- Escrever DAGs com a **TaskFlow API** (`@dag`, `@task`) e com operadores clássicos (`BashOperator`, `SparkSubmitOperator`), passando dados entre tasks por **XCom**.
- Testar um DAG sem o scheduler (`airflow dags test`, `airflow tasks render`).
- Configurar **Connections**, **Variables** e **Pools** pela CLI.
- Explicar **logical date** e **data interval**, e a diferença entre `CronTriggerTimetable` e `CronDataIntervalTimetable` no Airflow 3.
- Processar o histórico com **backfill**, reprocessar um mês com `airflow tasks clear` e justificar por que a carga precisa ser **idempotente** e **atômica**.
- Tornar um pipeline resiliente com **retries**, **callbacks de falha** e **trigger rules**.
- Esperar a chegada de um arquivo com um **sensor deferrable** e explicar o papel do **Triggerer**.
- Encadear pipelines por dados com **Assets** e usar **Dynamic Task Mapping** e **branching**.
- *(Parte 6, avançada)* Ingerir fontes com carga **full**, **delta** e **CDC** (Debezium + Kafka), agendar por **partições** (`CronPartitionTimetable`, `PartitionedAssetTimetable`) e reprocessar um dia com `airflow dags clear --partition-key`.
- Escrever pipelines **sem roteiro**: cada parte termina com um desafio, conferido por um verificador automático.

---

## Pré-requisitos

- Acesso ao **AWS Academy** (o ambiente é uma instância EC2 de **8 GB de RAM** criada pelo script `launch-lab.sh`, logo a seguir).
- Um navegador. Nada precisa ser instalado: o Airflow, o cluster Spark, o PostgreSQL e os dados já vêm prontos no ambiente.
- Noções de Python e de DataFrames do Spark (as do curso bastam).
- Para a Parte 6 (opcional): uma **segunda instância EC2** (4 GB de RAM), criada pelo script `launch-lab-fontes.sh`.

Fora da aula, o mesmo ambiente roda em qualquer máquina com **Docker** — veja o [Apêndice D](#d-execução-local).

---

## Índice

[O ambiente](#o-ambiente)

**Parte 1 — Fundamentos**

1. [Por que orquestrar?](#1-por-que-orquestrar)
2. [A arquitetura do Airflow 3 no laboratório](#2-a-arquitetura-do-airflow-3-no-laboratório)
3. [O primeiro DAG](#3-o-primeiro-dag)

[Desafio 1: quantos pedidos a mais?](#desafio-1-quantos-pedidos-a-mais)

**Parte 2 — O pipeline de pedidos**

4. [Preparando o terreno: dados, Connections, Pool e tabela](#4-preparando-o-terreno-dados-connections-pool-e-tabela)
5. [O job PySpark](#5-o-job-pyspark)
6. [O DAG `pedidos_mensal`](#6-o-dag-pedidos_mensal)

[Desafio 2: o ranking de produtos](#desafio-2-o-ranking-de-produtos)

**Parte 3 — O tempo no Airflow**

7. [Logical date, data interval, catchup e backfill](#7-logical-date-data-interval-catchup-e-backfill)

[Desafio 3: o DAG herdado](#desafio-3-o-dag-herdado)

**Parte 4 — Resiliência**

8. [Retries, callbacks e trigger rules](#8-retries-callbacks-e-trigger-rules)
9. [Sensores deferrable e o Triggerer](#9-sensores-deferrable-e-o-triggerer)

[Desafio 4: o arquivo do parceiro](#desafio-4-o-arquivo-do-parceiro)

**Parte 5 — Pipelines encadeados por dados**

10. [Assets, Dynamic Task Mapping e branching](#10-assets-dynamic-task-mapping-e-branching)
11. [Boas práticas](#11-boas-práticas)

[Desafio 5: destaques por UF](#desafio-5-destaques-por-uf)

**Parte 6 — Avançado: três fontes, três formas de captura** *(opcional)*

12. [A instância de fontes](#12-a-instância-de-fontes)
13. [Três formas de captura](#13-três-formas-de-captura)
14. [O relatório D-1](#14-o-relatório-d-1)
15. [Quando os dados não chegam na hora](#15-quando-os-dados-não-chegam-na-hora)
16. [Full, delta ou CDC?](#16-full-delta-ou-cdc)

[Desafio 6: o relatório de anteontem](#desafio-6-o-relatório-de-anteontem)

**Apêndices**

- [A. Referência rápida de comandos](#a-referência-rápida-de-comandos)
- [B. Encerrando o ambiente](#b-encerrando-o-ambiente)
- [C. Troubleshooting](#c-troubleshooting)
- [D. Execução local](#d-execução-local)

---

## O ambiente

O laboratório roda em uma instância **AWS EC2 com 8 GB de RAM** (`t3.large`) criada a partir do **AWS CloudShell**. A instância executa um container com o **code-server** (Visual Studio Code no navegador), o **Apache Airflow 3.4** com o banco de metadados no **PostgreSQL 16** e um **cluster Apache Spark 4.3** (1 master e 1 worker).

![Os serviços do laboratório dentro do container: code-server, os quatro componentes do Airflow, PostgreSQL e o cluster Spark](diagramas/02-ambiente-do-laboratorio.svg)

> **ATENÇÃO:**
> 1. **Região:** utilize sempre a região **Norte da Virgínia (`us-east-1`)** no Console AWS.
> 2. **Custos:** a instância EC2 e o volume EBS consomem créditos do seu laboratório AWS Academy. Ao encerrar a aula, garanta que a instância esteja parada (**Stopped**) ou aguarde o desligamento automático da sessão.
> 3. **Não recrie a máquina para continuar o trabalho:** cada execução do `launch-lab.sh` cria uma instância **nova e vazia**, com data e hora no nome. Se a sua instância já existir, siga as instruções de [Retomando o laboratório](#retomando-o-laboratório).

### Passo 1: Abrir o AWS CloudShell

1. Faça login no Console da AWS através do seu painel do AWS Academy.
2. Certifique-se de que a região selecionada no canto superior direito é **N. Virginia (`us-east-1`)**.
3. No topo do console, clique no ícone do **AWS CloudShell** (`>_`) ao lado da barra de pesquisa.
4. Aguarde o terminal do CloudShell carregar.

### Passo 2: Executar o script de provisionamento

No terminal do CloudShell, execute:

```sh
curl -sS https://raw.githubusercontent.com/labzinho/airflow-orchestration-demo/main/launch-lab.sh | bash

```

O script realiza de forma automatizada:

- Descoberta da VPC padrão e de uma Subnet numa zona que ofereça o tipo `t3.large` (8 GB de RAM).
- Configuração do Security Group `lab-airflow-sg`, liberando as portas `8080` (IDE), `8081` (Airflow), `9090` e `8082` (Spark) e `22` (SSH).
- Lançamento de uma nova instância EC2 `lab-airflow-orchestration-AAAA-MM-DD_HH_MI_SS` (Ubuntu 24.04, 20 GB gp3).
- Instalação do Docker e inicialização do container `airflow-lab`.
- Exibição do IP público e dos links de acesso.

### Passo 3: Acessar a IDE

1. Abra no navegador o link exibido ao final do script: `http://<IP-PUBLICO>:8080`.
2. Caso a página não responda, **aguarde de 3 a 5 minutos** para que o Docker conclua o download da imagem e atualize o navegador.
3. O code-server abre diretamente na IDE, sem solicitar senha.
4. Abra um terminal: menu superior (três linhas horizontais) > **Terminal** > **New Terminal**.

![Menu do code-server aberto: ícone de três linhas no canto superior esquerdo, item Terminal e, no submenu, New Terminal](images/ide-01-menu-terminal.png)

O terminal abre na parte de baixo da IDE. Teste com o comando `svc-status`, que lista os serviços do laboratório:

![Terminal do code-server na parte inferior da tela, com a saída do comando svc-status mostrando os sete serviços no estado UP](images/ide-02-terminal-svc-status.png)

> **Atenção!** Todos os comandos deste laboratório são executados no **terminal do code-server**. O CloudShell só serve para criar a instância.

As outras interfaces web ficam no mesmo IP:

| Interface | Endereço | Para quê |
|---|---|---|
| **IDE (code-server)** | `http://<IP-PUBLICO>:8080` | Editar arquivos e rodar os comandos do roteiro |
| **Airflow** | `http://<IP-PUBLICO>:8081` | Acompanhar DAGs, execuções, tasks e logs (sem login) |
| **Spark Master** | `http://<IP-PUBLICO>:9090` | Ver o worker e os jobs submetidos pelo Airflow |

### Retomando o laboratório

Se a sessão do AWS Academy expirar, a instância será parada. **Não execute o `launch-lab.sh` novamente:** ele criaria uma instância nova, sem o seu trabalho.

1. No Console AWS (`us-east-1`), acesse **EC2** > **Instances**.
2. Selecione a sua instância **`lab-airflow-orchestration-<data e hora>`** (se houver mais de uma, a mais recente) e clique em **Instance state** > **Start instance**.
3. Aguarde o status **Running** e copie o novo **Public IPv4 address** (ele muda a cada reinício).
4. Acesse `http://<NOVO_IP_PUBLICO>:8080`. O container reinicia automaticamente; os seus DAGs, as execuções registradas e as tabelas do PostgreSQL são preservados.

Se você já estiver na Parte 6, ligue também a instância **`lab-airflow-fontes-<data e hora>`**. O IP privado dela não muda, e o nome `fontes` volta a apontar para ele sozinho.

### O que acontece na subida do container

O banco de metadados do Airflow já vem criado e migrado dentro da imagem. Na subida, o container só precisa iniciar os serviços, o que leva cerca de **10 segundos**. Acompanhe pelo log de inicialização:

```sh
# 0.1
cat /var/log/lab/boot.log

```

Output esperado:
```
[boot] 2026-11-27 12:22:56 Iniciando os servicos do laboratorio...
[postgres] Iniciado (PID 60, log: /var/log/lab/postgres.log).
[spark-master] Iniciado (PID 94, log: /var/log/lab/spark-master.log).
[spark-worker] Iniciado (PID 230, log: /var/log/lab/spark-worker.log).
[api-server] Iniciado (PID 352, log: /var/log/lab/api-server.log).
[scheduler] Iniciado (PID 440, log: /var/log/lab/scheduler.log).
[dag-processor] Iniciado (PID 479, log: /var/log/lab/dag-processor.log).
[triggerer] Iniciado (PID 521, log: /var/log/lab/triggerer.log).
[boot] Airflow API Server respondendo em http://localhost:8081
SERVICO        ESTADO PID      PORTA
-------        ------ ---      -----
postgres       UP     60       5432
spark-master   UP     94       7077 (UI 9090)
spark-worker   UP     230      UI 8082
api-server     UP     352      8081
scheduler      UP     440      -
dag-processor  UP     479      -
triggerer      UP     521      -
[boot] 2026-11-27 12:23:13 Ambiente pronto.
```

Se o arquivo ainda não tiver chegado em `Ambiente pronto.`, aguarde alguns segundos e repita o comando.

### Verificando o ambiente

Confira se tudo está no lugar:

```sh
# 0.2
curl -sS https://raw.githubusercontent.com/labzinho/airflow-orchestration-demo/main/scripts/check.sh | bash

```

Output esperado:
```
Memória da Máquina
  ✓ Memória RAM detectada: 7816 MB

Ferramentas
  ✓ airflow
  ✓ spark-submit
  ✓ psql
  ✓ jq
  ✓ tree
  ✓ svc-status
  ✓ aguardar-dag

Serviços
  ✓ postgres: UP
  ✓ spark-master: UP
  ✓ spark-worker: UP
  ✓ api-server: UP
  ✓ scheduler: UP
  ✓ dag-processor: UP
  ✓ triggerer: UP

Airflow
  ✓ Airflow versão 3.4.0
  ✓ Executor: LocalExecutor
  ✓ metadatabase: healthy
  ✓ scheduler: healthy
  ✓ dag_processor: healthy
  ✓ triggerer: healthy

Spark
  ✓ Spark Master com 1 worker(s) ativo(s), 2 cores
  ✓ Spark version 4.3.0

Dados de origem
  ✓ 25 arquivos mensais de pedidos (2024-01 a 2026-01)
  ✓ banco ecommerce acessível

Resultado
  Ambiente pronto para o laboratório.
```

### Convenções

Cada bloco de comando do roteiro tem na primeira linha um rótulo, como `# 3.b.1` (seção 3, subseção 3.b, primeiro bloco). Nos **desafios** do fim de cada parte, os rótulos começam com `D` (`# D2.1`), e não há solução para copiar: o código é seu. Os blocos sem rótulo, logo depois, mostram a saída esperada. Trechos longos de log foram resumidos com `[...]`.

Alguns valores **mudam a cada execução**: datas e horas de execução, identificadores de execução (`manual__2026-...`), PIDs e durações. Os seus vão diferir dos do texto, e isso é esperado. Já os nomes de DAGs e tasks, os estados finais (`success`, `failed`) e os números calculados a partir dos dados (pedidos, faturamento), esses sim, devem bater.

O comando `aguardar-dag <dag_id>` é um atalho deste laboratório: ele espera o Airflow registrar o DAG e terminar as execuções em andamento e, no fim, mostra o estado de cada uma. É a mesma informação que aparece na UI do Airflow e em `airflow dags list-runs <dag_id>`. Enquanto ele espera, vale acompanhar a execução na UI.

Os comandos funcionam a partir de qualquer pasta, mas os arquivos são criados em `~/project` (a pasta aberta na IDE). Algumas seções guardam o identificador de uma execução na variável `$RUN_ID`; se você abrir um novo terminal no meio de uma seção, rode de novo o bloco que a define.

---

# Parte 1 — Fundamentos

## 1. Por que orquestrar?

Imagine o pipeline mensal de pedidos agendado no `cron` de um servidor:

```
0 2 1 * *  /opt/pipelines/pedidos.sh
```

Funciona até o primeiro problema. Se o job Spark falhar às 2h, ninguém fica sabendo até alguém reclamar do relatório. Se o arquivo do mês atrasar, o script roda sobre dados incompletos. Se for preciso reprocessar os últimos seis meses, alguém edita o script e roda à mão, mês a mês. E se o servidor ficar desligado no dia 1º, aquele mês simplesmente não roda.

Um **orquestrador** trata o pipeline como um conjunto de **tarefas com dependências** e guarda o estado de cada execução num banco de dados. A partir daí ele consegue:

| Necessidade | `cron` | Orquestrador |
|---|---|---|
| Ordem entre etapas (extrair → transformar → carregar) | Um script único; se falhar no meio, recomeça do zero | Dependências explícitas; retoma da etapa que falhou |
| Falha transitória (rede, API fora do ar) | Falha e pronto | Novas tentativas automáticas (*retries*) |
| Saber o que rodou, quando e com qual resultado | Logs espalhados, quando existem | Histórico de cada execução e de cada tarefa, com logs |
| Reprocessar um período | Manual | *Backfill* e *clear* por intervalo de datas |
| Esperar um arquivo ou outro pipeline | `sleep` e torcida | Sensores e gatilhos por dados (*Assets*) |
| Alertar em caso de falha | Não | *Callbacks*, e-mail, Slack etc. |

![Comparação entre um script agendado no cron e o mesmo pipeline como um DAG no Airflow, com retries, histórico e reprocessamento](diagramas/01-cron-vs-orquestrador.svg)

No Airflow, o pipeline é um **DAG** (*Directed Acyclic Graph*): um arquivo Python que declara as **tasks** e as dependências entre elas. Cada execução do DAG é um **DAG run** e cada execução de uma task dentro dele é uma **task instance**. O Airflow **não processa dados**: ele decide *quando* e *em que ordem* cada task roda, e as tasks é que fazem o trabalho (um comando bash, uma consulta SQL, um job Spark).

| Termo | O que é | No pipeline de pedidos |
|---|---|---|
| **DAG** | O pipeline: tasks + dependências + agenda | `pedidos_mensal` |
| **Task** | Uma etapa do DAG | `extrair`, `transformar`, `carregar` |
| **Operator** | O "tipo" da task (o que ela sabe fazer) | `BashOperator`, `SparkSubmitOperator`, `@task` (Python) |
| **DAG run** | Uma execução do DAG | O processamento de março de 2024 |
| **Task instance** | Uma execução de uma task num DAG run | `transformar` de março de 2024, tentativa 1 |

## 2. A arquitetura do Airflow 3 no laboratório

O Airflow não é um programa único: são vários serviços que conversam por meio do **banco de metadados**.

![Arquitetura do Airflow 3: DAG Processor lê os arquivos, Scheduler decide o que rodar, executor dispara as tasks, que falam com o API Server pela Task Execution API; tudo registrado no banco de metadados](diagramas/03-arquitetura-airflow3.svg)

| Componente | Papel |
|---|---|
| **DAG Processor** | Lê os arquivos `.py` da pasta de DAGs, executa o código de topo de cada um e grava a versão serializada do DAG no banco |
| **Scheduler** | Decide quais DAG runs e task instances criar e quando cada task está pronta para rodar; entrega as prontas ao **executor** |
| **Executor** | Define *onde* as tasks rodam. Aqui é o `LocalExecutor`: subprocessos na mesma máquina. Em produção é comum o `CeleryExecutor` ou o `KubernetesExecutor` |
| **API Server** | Serve a UI e a API REST e, novidade do Airflow 3, a **Task Execution API**: as tasks não acessam mais o banco diretamente, falam com o API Server |
| **Triggerer** | Acompanha tasks *deferred* (sensores e operadores assíncronos), sem ocupar um slot de execução (seção 9) |
| **Banco de metadados** | PostgreSQL com o estado de tudo: DAGs, execuções, tasks, Connections, Variables, XComs |

### 2.a. Os serviços do laboratório

Neste ambiente, cada componente é um processo dentro do container. O comando `svc-status` mostra o estado de cada um:

```sh
# 2.a.1
svc-status

```

Output esperado:
```
SERVICO        ESTADO PID      PORTA
-------        ------ ---      -----
postgres       UP     60       5432
spark-master   UP     94       7077 (UI 9090)
spark-worker   UP     230      UI 8082
api-server     UP     352      8081
scheduler      UP     440      -
dag-processor  UP     479      -
triggerer      UP     521      -
```

Os logs de cada serviço ficam em `/var/log/lab/<serviço>.log`. Os comandos `svc-stop`, `svc-start` e `svc-restart <serviço>` param e iniciam cada um (você vai precisar deles na seção 9).

### 2.b. A configuração: `airflow.cfg`

A configuração do Airflow fica em `$AIRFLOW_HOME/airflow.cfg`. Neste laboratório o arquivo contém só o que difere do padrão:

```sh
# 2.b.1
grep -vE '^\s*(#|$)' $AIRFLOW_HOME/airflow.cfg | sed -E 's/^(fernet_key|jwt_secret) = .*/\1 = (gerado no primeiro boot)/'

```

Output esperado:
```
[core]
dags_folder = /home/barbosa/project/dags
executor = LocalExecutor
parallelism = 8
load_examples = False
dags_are_paused_at_creation = True
execution_api_server_url = http://localhost:8081/execution/
simple_auth_manager_all_admins = True
fernet_key = (gerado no primeiro boot)
[database]
sql_alchemy_conn = postgresql+psycopg2://airflow:airflow@localhost:5432/airflow
[api]
host = 0.0.0.0
port = 8081
workers = 1
[api_auth]
jwt_secret = (gerado no primeiro boot)
[dag_processor]
refresh_interval = 10
```

Qualquer opção também pode ser definida por variável de ambiente no formato `AIRFLOW__<SEÇÃO>__<CHAVE>` (por exemplo, `AIRFLOW__CORE__EXECUTOR`), que tem precedência sobre o arquivo. Para consultar o valor efetivo de uma opção, seja qual for a origem:

```sh
# 2.b.2
airflow config get-value core executor
airflow config get-value dag_processor refresh_interval

```

Output esperado:
```
LocalExecutor
10
```

### 2.c. A saúde dos componentes

O API Server expõe um endpoint de saúde que consulta o banco de metadados e o último *heartbeat* (sinal de vida) de cada componente:

```sh
# 2.c.1
curl -s http://localhost:8081/api/v2/monitor/health | jq '{metadatabase: .metadatabase.status, scheduler: .scheduler.status, dag_processor: .dag_processor.status, triggerer: .triggerer.status}'

```

Output esperado:
```
{
  "metadatabase": "healthy",
  "scheduler": "healthy",
  "dag_processor": "healthy",
  "triggerer": "healthy"
}
```

Abra agora a UI do Airflow em `http://<IP-PUBLICO>:8081`. A lista de DAGs está vazia: vamos criar o primeiro.

## 3. O primeiro DAG

### 3.a. Escrevendo o DAG com a TaskFlow API

Um DAG é um arquivo Python na pasta de DAGs (`~/project/dags`). Com a **TaskFlow API**, uma função decorada com `@dag` é o pipeline e cada função decorada com `@task` é uma task:

```sh
# 3.a.1
cat > ~/project/dags/ola_airflow.py <<'EOF'
from datetime import datetime

from airflow.sdk import dag, task


@dag(
    schedule=None,                     # sem agenda: so roda quando disparado
    start_date=datetime(2024, 1, 1),
    catchup=False,
    tags=["lab"],
)
def ola_airflow():

    @task
    def dizer_ola():
        print("Ola do Airflow!")
        return "Airflow"               # o retorno vira um XCom

    @task
    def cumprimentar(nome: str):
        print(f"{nome} cumprimenta o Spark!")

    # chamar uma task com o resultado de outra cria a dependencia dizer_ola >> cumprimentar
    cumprimentar(dizer_ola())


ola_airflow()
EOF

```

Repare em três detalhes:
- O DAG só existe para o Airflow porque a função `ola_airflow()` é **chamada** na última linha.
- `schedule=None` faz o DAG rodar apenas quando alguém o dispara.
- O valor retornado por `dizer_ola` chega a `cumprimentar` por um **XCom** (*cross-communication*): o Airflow grava o retorno no banco e o entrega à task seguinte, que pode rodar em outro processo ou até em outra máquina.

### 3.b. O DAG Processor encontra o arquivo

O DAG Processor procura arquivos novos a cada 10 segundos neste laboratório (o padrão do Airflow é 300). Espere o DAG ser registrado e liste os DAGs:

```sh
# 3.b.1
aguardar-dag ola_airflow
airflow dags list

```

Output esperado:
```
[aguardar-dag] DAG ola_airflow registrado.
[aguardar-dag] Nenhuma execucao de ola_airflow ate agora.
dag_id      | fileloc                                   | owners  | is_paused | bundle_name | bundle_version
============+===========================================+=========+===========+=============+===============
ola_airflow | /home/barbosa/project/dags/ola_airflow.py | airflow | True      | dags-folder | None
```

Se o arquivo tiver um erro de Python, o DAG não aparece na lista. O erro fica registrado e pode ser consultado com:

```sh
# 3.b.2
airflow dags list-import-errors

```

Output esperado:
```
No data found
```

### 3.c. Testando sem o scheduler: `airflow dags test`

Antes de agendar qualquer coisa, teste o DAG inteiro num único processo, sem scheduler e sem executor. É o equivalente a rodar um script localmente:

```sh
# 3.c.1
airflow dags test ola_airflow 2>&1 | grep -E '^Ola do|cumprimenta o Spark|DagRun Finished' | sed -E 's/(DagRun Finished: dag_id=[a-z_]+).*(state=[a-z]+).*/\1 ... \2/'

```

Output esperado:
```
Ola do Airflow!
Airflow cumprimenta o Spark!
2026-11-27T12:23:46.298708Z [info     ] DagRun Finished: dag_id=ola_airflow ... state=success
```

O `grep` filtra o que as tasks imprimiram e a linha final do log, que o `sed` encurta; rode só `airflow dags test ola_airflow` para ver o log completo.

### 3.d. Execução de verdade: despausar e disparar

Todo DAG novo nasce **pausado** (`dags_are_paused_at_creation = True`): o scheduler ignora DAGs pausados. Despause e dispare uma execução manual:

```sh
# 3.d.1
airflow dags unpause ola_airflow >/dev/null
airflow dags trigger ola_airflow >/dev/null
aguardar-dag ola_airflow

```

Output esperado:
```
[aguardar-dag] DAG ola_airflow registrado.
[aguardar-dag] Execucoes de ola_airflow:
  manual__2026-11-27T12:23:42.086062+00:00  success
  manual__2026-11-27T12:23:51.212677+00:00  success
```

A primeira execução da lista é a do `airflow dags test`, que também fica registrada no banco. A segunda percorreu o caminho de produção: o `trigger` criou o DAG run no banco, o **scheduler** viu as tasks prontas e as entregou ao **executor**, que as rodou em subprocessos.

Abra a UI do Airflow (`http://<IP-PUBLICO>:8081`). O menu **Dags**, na barra lateral esquerda, lista os DAGs com a última execução e o histórico recente de cada um. Por enquanto, só existe o `ola_airflow`, com as duas execuções:

![Lista de DAGs na UI do Airflow 3 com um único cartão, o do ola_airflow: tag lab, última execução e, à direita, duas barras verdes com as execuções recentes, o botão de pausa e o botão de disparo](images/airflow-01-lista-de-dags.png)

Clique em `ola_airflow`. O DAG abre na visão **Grade** (*Grid*: cada coluna é um DAG run e cada quadrado, uma task instance; verde = `success`). Clique na barra mais à direita, a execução mais recente. No alto do painel esquerdo, três botões alternam entre as visões **Grade**, **Gantt** e **Gráfico** (*Graph*: o grafo de dependências). Tecle `g` para ir ao **Gráfico** (a tecla alterna entre Grade e Gráfico). A UI guarda a última visão escolhida e a usa também nos outros DAGs:

![Visão Gráfico da execução mais recente do DAG ola_airflow: as tasks dizer_ola e cumprimentar ligadas por uma aresta, ambas em success; à direita, os detalhes da execução, com tipo Manual e duração](images/airflow-02-ola-airflow-graph.png)

Clique na task `cumprimentar`, no grafo. O painel da direita passa a mostrar a task instance, já na aba **Logs** (o primeiro ícone da fileira de abas). A saída do `print` é a linha `INFO - Airflow cumprimenta o Spark!`. Os grupos ▶ *Log message source details* e ▶ *Pre Execute* vêm fechados e guardam mensagens do próprio Airflow:

![Visão Gráfico com a task cumprimentar selecionada; à direita, a aba Logs da task instance, com os grupos Log message source details e Pre Execute fechados e as linhas 4 e 5 cortadas pela largura do painel](images/airflow-03-logs-da-task.png)

O painel é estreito e corta as linhas compridas. Para ler o log inteiro, tecle `f` (tela cheia; `Esc` volta):

![Log da task cumprimentar em tela cheia: linha 4 com INFO - Airflow cumprimenta o Spark! e linha 5 com INFO - Done. Returned value was: None](images/airflow-03b-logs-tela-cheia.png)

Em algumas execuções, a linha do `print` aparece mais abaixo, dentro de um grupo ▶ *Post Execute*. O Airflow recebe a saída da task e as próprias mensagens por canais diferentes, e a ordem entre elas pode variar. Quando não sobra nenhuma linha dentro do *Post Execute*, a UI esconde o grupo.

Clique agora na task `dizer_ola`, no grafo. A aba **XCom** (o terceiro ícone, ⇄) mostra o valor devolvido pela função, guardado com a chave `return_value`:

![Visão Gráfico com a task dizer_ola selecionada; à direita, a aba XCom com uma entrada: chave return_value e valor Airflow](images/airflow-04-xcom.png)

### 3.e. Estados e logs pela CLI

O estado de cada task instance de uma execução:

```sh
# 3.e.1
RUN_ID=$(airflow dags list-runs ola_airflow -o json | jq -r '.[0].run_id')
airflow tasks states-for-dag-run ola_airflow "$RUN_ID" -o json | jq -r '.[] | "\(.task_id): \(if (.state // "") == "" then "sem estado" else .state end)"' | sort

```

Output esperado:
```
cumprimentar: success
dizer_ola: success
```

Os logs das tasks ficam em `$AIRFLOW_HOME/logs`, um arquivo por tentativa (`attempt=1.log`), organizados por DAG, execução e task:

```sh
# 3.e.2
tree $AIRFLOW_HOME/logs/dag_id=ola_airflow/run_id=$RUN_ID

```

Output esperado:
```
/home/barbosa/airflow/logs/dag_id=ola_airflow/run_id=manual__2026-11-27T12:23:51.212677+00:00
├── task_id=cumprimentar
│   └── attempt=1.log
└── task_id=dizer_ola
    └── attempt=1.log

3 directories, 2 files
```

No Airflow 3 cada linha do log é um objeto JSON. Para ver só o que a task imprimiu:

```sh
# 3.e.3
jq -r 'select(.logger == "task.stdout") | .event' $AIRFLOW_HOME/logs/dag_id=ola_airflow/run_id=$RUN_ID/task_id=cumprimentar/attempt=1.log

```

Output esperado:
```
Airflow cumprimenta o Spark!
```

---

## Desafio 1: quantos pedidos a mais?

Até aqui, você copiou e colou. Cada parte termina com um **desafio**: um pedido do negócio, sem o código pronto. Você escreve a solução com o que a parte ensinou, testa do seu jeito e, no fim, roda o **verificador**: ele confere o código e executa o DAG para ver se o resultado está certo. Se algo falhar, ele diz o quê e dá uma dica.

O time comercial quer saber quanto o número de pedidos cresceu de janeiro para fevereiro de 2024.

**O que entregar:** o arquivo `~/project/dags/desafio_1.py`, com o DAG `desafio_1`:
- sem agenda (só roda quando disparado) e com a tag `desafio`;
- uma task `contar_pedidos(ano_mes)` que conta os pedidos do arquivo `/opt/lab-dados/pedidos/pedidos-<ano_mes>.csv.gz` (sem a linha de cabeçalho) e devolve `{"ano_mes": ..., "pedidos": ...}`;
- essa **mesma** task usada duas vezes, para `2024-01` e para `2024-02`;
- uma task `comparar` que recebe as duas contagens e imprime exatamente:
  ```
  [desafio_1] 2024-01 -> 2024-02: 1400 -> 1600 pedidos (+14.3%)
  ```

Teste com `airflow dags test desafio_1` (seção 3.c) até a linha aparecer. Depois, rode o verificador:

```sh
# D1.1
curl -sS https://raw.githubusercontent.com/labzinho/airflow-orchestration-demo/main/scripts/desafio.py | python3 - 1

```

Output esperado:
```
Verificando o desafio 1

Código
  ✓ /home/barbosa/project/dags/desafio_1.py existe
  ✓ DAG desafio_1 carregado sem erros
  ✓ sem agenda (schedule=None)
  ✓ duas tasks contar_pedidos (a mesma função chamada duas vezes)
  ✓ comparar recebe as duas contagens (fan-in por XCom)

Execução (airflow dags test)
  ✓ o DAG run terminou em success
  ✓ comparar imprimiu: [desafio_1] 2024-01 -> 2024-02: 1400 -> 1600 pedidos (+14.3%)

Desafio 1 concluído!
```

<details>
<summary>Dicas (abra só se travar)</summary>

- O arquivo é compactado: `gzip.open(caminho, "rt")` o abre como texto.
- Chamar a mesma task duas vezes cria duas tasks: `contar_pedidos` e `contar_pedidos__1`.
- Uma variação com sinal e uma casa decimal: `f"{variacao:+.1f}%"`.

</details>

Uma solução possível está em [`desafios/gabarito/desafio_1.py`](desafios/gabarito/desafio_1.py). Compare com a sua **depois** de passar no verificador: há mais de um jeito certo.

---

# Parte 2 — O pipeline de pedidos

O pipeline que vamos construir processa, a cada mês, o arquivo de pedidos daquele mês:

![Pipeline pedidos_mensal: extrair copia o arquivo do mês para a camada raw, transformar agrega com Spark e grava Parquet na camada curated, carregar grava na tabela vendas_uf do PostgreSQL e atualiza o Asset que dispara o relatorio_vendas](diagramas/04-pipeline-pedidos.svg)

| Task | Operador | O que faz |
|---|---|---|
| `extrair` | `BashOperator` | Copia `pedidos-AAAA-MM.csv.gz` do sistema de origem (`/opt/lab-dados/pedidos`) para a camada *raw* do datalake |
| `transformar` | `SparkSubmitOperator` | Submete ao cluster Spark um job PySpark que agrega os pedidos do mês por UF e grava Parquet na camada *curated* |
| `carregar` | `@task` (Python) | Lê o Parquet e grava o resultado na tabela `vendas_uf` do PostgreSQL |

## 4. Preparando o terreno: dados, Connections, Pool e tabela

### 4.a. Os dados de origem

São 25 arquivos mensais de pedidos, de janeiro de 2024 a janeiro de 2026 (os mesmos do curso de Spark):

```sh
# 4.a.1
ls /opt/lab-dados/pedidos | head -3
ls /opt/lab-dados/pedidos/*.csv.gz | wc -l
zcat /opt/lab-dados/pedidos/pedidos-2024-01.csv.gz | head -4

```

Output esperado:
```
LICENSE
pedidos-2024-01.csv.gz
pedidos-2024-02.csv.gz
25
ID_PEDIDO;PRODUTO;VALOR_UNITARIO;QUANTIDADE;DATA_CRIACAO;UF;ID_CLIENTE
452e8f9f-54d6-48fa-95a1-0d50a9568730;LIQUIDIFICADOR;300.0;1;2024-01-22T15:44:45;AL;7156
53d6cc71-961f-446f-b545-d12ac83bf478;MONITOR;600.0;1;2024-01-18T06:22:15;MG;4522
30dcfd9e-9883-488a-8598-c7d2d918adc4;TABLET;1100.0;1;2024-01-15T19:13:50;MA;373
```

### 4.b. Connections

Credenciais e endereços de sistemas externos não vão no código do DAG: ficam em **Connections**, guardadas no banco de metadados (as senhas criptografadas com a `fernet_key`). O DAG só se refere ao `conn_id`. Crie as três que o laboratório usa:

```sh
# 4.b.1
airflow connections add spark_default --conn-type spark --conn-host spark://localhost --conn-port 7077
airflow connections add postgres_ecommerce --conn-uri postgresql://barbosa@localhost:5432/ecommerce
airflow connections add fs_default --conn-type fs --conn-extra '{"path": "/"}'

```

Output esperado:
```
Successfully added `conn_id`=spark_default
conn_id       | conn_type | host              | login | port | extra
==============+===========+===================+=======+======+======
spark_default | spark     | spark://localhost | None  | 7077 | {}

Successfully added `conn_id`=postgres_ecommerce
conn_id            | conn_type | host      | login   | port | extra
===================+===========+===========+=========+======+======
postgres_ecommerce | postgres  | localhost | barbosa | 5432 | {}

Successfully added `conn_id`=fs_default
2026-11-27T12:24:14.945365Z [warning  ] Skipping masking for a secret as it's too short (<5 chars) [airflow._shared.secrets_masker.secrets_masker] loc=secrets_masker.py:619
conn_id    | conn_type | host | login | port | extra
===========+===========+======+=======+======+==============
fs_default | fs        | None | None  | None | {'path': '/'}
```

| `conn_id` | Usada por | Aponta para |
|---|---|---|
| `spark_default` | `SparkSubmitOperator` (seção 6) | O Spark Master do laboratório (`spark://localhost:7077`) |
| `postgres_ecommerce` | `PostgresHook` (seção 6) | O banco `ecommerce` no PostgreSQL local |
| `fs_default` | `FileSensor` (seção 9) | O sistema de arquivos local |

```sh
# 4.b.2
airflow connections list -o table

```

Output esperado:
```
conn_id            | conn_type
===================+==========
spark_default      | spark
postgres_ecommerce | postgres
fs_default         | fs
```

As mesmas Connections aparecem na UI em **Administração > Conexões** (ícone de engrenagem na barra lateral).

### 4.c. Um Pool para o cluster Spark

O cluster Spark do laboratório tem 2 cores. Se vários meses forem processados ao mesmo tempo, os jobs disputam esses cores e todos ficam lentos. Um **Pool** limita quantas tasks rodam ao mesmo tempo sobre um recurso compartilhado, seja qual for o DAG:

```sh
# 4.c.1
airflow pools set spark 1 "Jobs submetidos ao cluster Spark do laboratorio"
airflow pools list

```

Output esperado:
```
Pool spark created
pool         | slots | description                                     | include_deferred | team_name
=============+=======+=================================================+==================+==========
default_pool | 128   | Default pool                                    | False            | None
spark        | 1     | Jobs submetidos ao cluster Spark do laboratorio | False            | None
```

O `default_pool` é onde caem as tasks sem pool definido.

### 4.d. A tabela de destino

A tabela é criada uma única vez, fora do pipeline:

```sh
# 4.d.1
psql -d ecommerce -c "
CREATE TABLE vendas_uf (
    ano_mes     char(7)       NOT NULL,
    uf          char(2)       NOT NULL,
    pedidos     int           NOT NULL,
    clientes    int           NOT NULL,
    faturamento numeric(14,2) NOT NULL,
    PRIMARY KEY (ano_mes, uf)
);"

```

Output esperado:
```
CREATE TABLE
```

## 5. O job PySpark

### 5.a. O código

O job recebe o mês (`AAAA-MM`) como argumento, lê o arquivo da camada *raw* e grava o agregado por UF, em Parquet, na camada *curated*:

```sh
# 5.a.1
cat > ~/project/jobs/vendas_mensais.py <<'EOF'
"""Agrega os pedidos de um mes por UF. Uso: spark-submit vendas_mensais.py AAAA-MM"""
import sys

from pyspark.sql import SparkSession, functions as F

ano_mes = sys.argv[1]
DATALAKE = "/home/barbosa/project/datalake"

spark = (SparkSession.builder
         .appName(f"vendas_mensais_{ano_mes}")
         # sobrescreve so as particoes presentes no DataFrame (o mes processado)
         .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

pedidos = (spark.read
           .option("header", True)
           .option("sep", ";")
           .option("inferSchema", True)
           .csv(f"{DATALAKE}/raw/pedidos/ano_mes={ano_mes}"))

vendas_uf = (pedidos
             .withColumn("valor_total", F.col("VALOR_UNITARIO") * F.col("QUANTIDADE"))
             .groupBy(F.col("UF").alias("uf"))
             .agg(F.count("*").alias("pedidos"),
                  F.countDistinct("ID_CLIENTE").alias("clientes"),
                  F.round(F.sum("valor_total"), 2).alias("faturamento"))
             .withColumn("ano_mes", F.lit(ano_mes)))

(vendas_uf.coalesce(1)
 .write.mode("overwrite")
 .partitionBy("ano_mes")
 .parquet(f"{DATALAKE}/curated/vendas_uf"))

vendas_uf.orderBy(F.desc("faturamento")).show(3)
print(f"[vendas_mensais] {ano_mes}: {pedidos.count()} pedidos em {vendas_uf.count()} UFs")
spark.stop()
EOF

```

Dois detalhes importam para o orquestrador:
- **O mês vem de fora.** O job não calcula "o mês passado" sozinho: quem diz qual mês processar é o Airflow. Assim o mesmo job serve para a execução mensal e para reprocessar qualquer mês do histórico.
- **`partitionBy("ano_mes")` com `partitionOverwriteMode=dynamic`.** Rodar o job duas vezes para o mesmo mês **substitui** a partição `ano_mes=AAAA-MM`, sem duplicar dados nem apagar os outros meses. O job é **idempotente**.

### 5.b. Teste manual, sem o Airflow

Antes de entregar o job ao orquestrador, teste-o direto com o `spark-submit`. Primeiro, faça à mão o papel da futura task `extrair`:

```sh
# 5.b.1
mkdir -p ~/project/datalake/raw/pedidos/ano_mes=2025-12
cp /opt/lab-dados/pedidos/pedidos-2025-12.csv.gz ~/project/datalake/raw/pedidos/ano_mes=2025-12/
spark-submit --master spark://localhost:7077 ~/project/jobs/vendas_mensais.py 2025-12 2>/dev/null

```

Output esperado:
```
+---+-------+--------+-----------+-------+
| uf|pedidos|clientes|faturamento|ano_mes|
+---+-------+--------+-----------+-------+
| RJ|    352|     350|   505200.0|2025-12|
| SP|    376|     369|   469900.0|2025-12|
| MG|    347|     344|   464750.0|2025-12|
+---+-------+--------+-----------+-------+
only showing top 3 rows
[vendas_mensais] 2025-12: 3600 pedidos em 20 UFs
```

O `2>/dev/null` esconde o log do Spark (que vai para a saída de erro). O datalake ficou assim:

```sh
# 5.b.2
tree ~/project/datalake

```

Output esperado:
```
/home/barbosa/project/datalake
├── curated
│   └── vendas_uf
│       └── ano_mes=2025-12
│           └── part-00000-04ab99eb-11f7-44a9-8714-e83572c431e4.c000.snappy.parquet
└── raw
    └── pedidos
        └── ano_mes=2025-12
            └── pedidos-2025-12.csv.gz

7 directories, 2 files
```

Na UI do Spark Master (`http://<IP-PUBLICO>:9090`), o job `vendas_mensais_2025-12` aparece em **Completed Applications**.

## 6. O DAG `pedidos_mensal`

### 6.a. O código

```sh
# 6.a.1
cat > ~/project/dags/pedidos_mensal.py <<'EOF'
"""Pipeline mensal de pedidos: extrai o arquivo do mes, agrega com Spark e carrega no PostgreSQL."""
from datetime import datetime, timedelta

import pyarrow.parquet as pq

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.providers.standard.operators.bash import BashOperator
from airflow.sdk import Asset, dag, task
from airflow.timetables.interval import CronDataIntervalTimetable

DATALAKE = "/home/barbosa/project/datalake"
VENDAS_UF = Asset("ecommerce.vendas_uf")

# Template Jinja: resolvido pelo Airflow na hora de rodar cada task (ex.: "2024-03")
ANO_MES = "{{ data_interval_start.strftime('%Y-%m') }}"


@dag(
    # todo dia 1 a 00:00 UTC, processando o mes que acabou de terminar (secao 7)
    schedule=CronDataIntervalTimetable("0 0 1 * *", timezone="UTC"),
    start_date=datetime(2024, 1, 1),
    end_date=datetime(2026, 1, 31),    # o ultimo arquivo disponivel e o de jan/2026
    catchup=False,
    max_active_runs=2,
    default_args={
        "retries": 1,
        "retry_delay": timedelta(seconds=30),
    },
    tags=["ecommerce"],
)
def pedidos_mensal():

    extrair = BashOperator(
        task_id="extrair",
        bash_command=(
            f"mkdir -p {DATALAKE}/raw/pedidos/ano_mes={ANO_MES} && "
            f"cp /opt/lab-dados/pedidos/pedidos-{ANO_MES}.csv.gz {DATALAKE}/raw/pedidos/ano_mes={ANO_MES}/ && "
            f"ls -l {DATALAKE}/raw/pedidos/ano_mes={ANO_MES}"
        ),
    )

    transformar = SparkSubmitOperator(
        task_id="transformar",
        conn_id="spark_default",
        application="/home/barbosa/project/jobs/vendas_mensais.py",
        application_args=[ANO_MES],
        name="vendas_mensais",
        pool="spark",                  # no maximo 1 job Spark por vez (secao 4.c)
    )

    @task(outlets=[VENDAS_UF])
    def carregar(data_interval_start=None, outlet_events=None):
        ano_mes = data_interval_start.strftime("%Y-%m")
        linhas = pq.read_table(f"{DATALAKE}/curated/vendas_uf/ano_mes={ano_mes}").to_pylist()

        hook = PostgresHook(postgres_conn_id="postgres_ecommerce")
        # DELETE + INSERT na mesma transacao: reprocessar o mes substitui os dados (idempotente)
        # e uma falha no meio nao deixa o mes pela metade (atomico)
        with hook.get_conn() as conn, conn.cursor() as cur:
            cur.execute("DELETE FROM vendas_uf WHERE ano_mes = %s", (ano_mes,))
            cur.executemany(
                "INSERT INTO vendas_uf (ano_mes, uf, pedidos, clientes, faturamento) VALUES (%s, %s, %s, %s, %s)",
                [(ano_mes, l["uf"], l["pedidos"], l["clientes"], l["faturamento"]) for l in linhas],
            )

        outlet_events[VENDAS_UF].extra = {"ano_mes": ano_mes}   # secao 10
        total = round(sum(l["faturamento"] for l in linhas), 2)
        print(f"{ano_mes}: {len(linhas)} UFs carregadas, faturamento {total}")
        return {"ano_mes": ano_mes, "ufs": len(linhas), "faturamento": total}

    extrair >> transformar >> carregar()


pedidos_mensal()
EOF

```

Os pontos principais:

| Trecho | Função |
|---|---|
| `ANO_MES = "{{ data_interval_start... }}"` | Um **template Jinja**. O texto só vira `2024-03` na hora da execução, com os dados daquele DAG run. Templates funcionam nos campos *templated* dos operadores, como `bash_command` e `application_args` |
| `schedule=CronDataIntervalTimetable(...)` | A agenda: mensal, processando o mês anterior (a seção 7 explica) |
| `end_date` e `catchup=False` | Até quando agendar e se o Airflow deve "recuperar" execuções perdidas (seção 7) |
| `max_active_runs=2` | No máximo dois meses em processamento ao mesmo tempo |
| `default_args` | Parâmetros aplicados a todas as tasks: uma nova tentativa 30 s depois de uma falha |
| `pool="spark"` | O `transformar` ocupa o único slot do Pool `spark` |
| `outlets=[VENDAS_UF]` | Ao terminar com sucesso, `carregar` registra que o **Asset** `ecommerce.vendas_uf` foi atualizado (seção 10) |
| `extrair >> transformar >> carregar()` | As dependências: o operador `>>` encadeia tasks |

### 6.b. As tasks do DAG

```sh
# 6.b.1
aguardar-dag pedidos_mensal
airflow tasks list pedidos_mensal

```

Output esperado:
```
[aguardar-dag] DAG pedidos_mensal registrado.
[aguardar-dag] Nenhuma execucao de pedidos_mensal ate agora.
carregar
extrair
transformar
```

Na UI, abra o `pedidos_mensal`. Como a UI guarda a última visão escolhida, ele abre no **Gráfico**, que você usou na seção 3.d; se abrir na **Grade**, tecle `g`. As três tasks aparecem encadeadas, com o operador de cada uma. O DAG ainda está pausado e não tem nenhuma execução:

![Visão Gráfico do DAG pedidos_mensal: extrair (BashOperator), transformar (SparkSubmitOperator) e carregar (@task) em sequência; à direita, os detalhes do DAG, com o botão de pausa desligado e o aviso Nenhuma execução do Dag](images/airflow-05-pedidos-mensal-graph.png)

### 6.c. Vendo o template resolvido: `airflow tasks render`

Como fica o comando do `extrair` na execução de 1º de abril de 2024? Essa execução processa o mês que acabou de terminar, **março** (a seção 7 explica o porquê):

```sh
# 6.c.1
airflow tasks render pedidos_mensal extrair 2024-04-01 2>/dev/null | grep -A3 'bash_command'

```

Output esperado:
```
# property: bash_command
# ----------------------------------------------------------
mkdir -p /home/barbosa/project/datalake/raw/pedidos/ano_mes=2024-03 && cp /opt/lab-dados/pedidos/pedidos-2024-03.csv.gz /home/barbosa/project/datalake/raw/pedidos/ano_mes=2024-03/ && ls -l /home/barbosa/project/datalake/raw/pedidos/ano_mes=2024-03
# ----------------------------------------------------------
```

### 6.d. Testando o DAG inteiro

`airflow dags test` também aceita a data da execução. Simule a execução de 1º de janeiro de 2026, que processa **dezembro de 2025**, o mesmo mês do teste manual da seção 5.b:

```sh
# 6.d.1
airflow dags test pedidos_mensal 2026-01-01 2>&1 | grep -E 'UFs carregadas|DagRun Finished' | sed -E 's/(DagRun Finished: dag_id=[a-z_]+).*(state=[a-z]+).*/\1 ... \2/'

```

Output esperado:
```
2025-12: 20 UFs carregadas, faturamento 4790540.0
2026-11-27T12:25:09.438090Z [info     ] DagRun Finished: dag_id=pedidos_mensal ... state=success
```

O resultado no PostgreSQL:

```sh
# 6.d.2
psql -d ecommerce -c "SELECT * FROM vendas_uf WHERE ano_mes = '2025-12' ORDER BY faturamento DESC LIMIT 5;"

```

Output esperado:
```
 ano_mes | uf | pedidos | clientes | faturamento
---------+----+---------+----------+-------------
 2025-12 | RJ |     352 |      350 |   505200.00
 2025-12 | SP |     376 |      369 |   469900.00
 2025-12 | MG |     347 |      344 |   464750.00
 2025-12 | ES |     347 |      345 |   458160.00
 2025-12 | GO |     188 |      186 |   277850.00
(5 rows)
```

---

## Desafio 2: o ranking de produtos

Além das vendas por UF, o time de compras quer o desempenho de **cada produto**, mês a mês, no PostgreSQL.

A tabela de destino:

```sh
# D2.1
psql -d ecommerce -c "
CREATE TABLE vendas_produto (
    ano_mes     char(7)       NOT NULL,
    produto     varchar(50)   NOT NULL,
    pedidos     int           NOT NULL,
    unidades    int           NOT NULL,
    faturamento numeric(14,2) NOT NULL,
    PRIMARY KEY (ano_mes, produto)
);"

```

**O que entregar:**
- o job `~/project/jobs/produtos_mensais.py`, que recebe o mês (`AAAA-MM`), lê a partição *raw* do mês e grava `~/project/datalake/curated/vendas_produto/ano_mes=AAAA-MM` com, por produto: `pedidos` (quantidade de linhas), `unidades` (soma de `QUANTIDADE`) e `faturamento` (soma de `VALOR_UNITARIO × QUANTIDADE`, com 2 casas);
- o DAG `desafio_2` em `~/project/dags/desafio_2.py`, com a mesma agenda do `pedidos_mensal` e três tasks:
  - `extrair`: copia o arquivo do mês para a camada *raw*;
  - `transformar`: um `SparkSubmitOperator` no Pool `spark`, com o mês passado por **template**;
  - `carregar`: grava o mês na tabela `vendas_produto` e pode rodar quantas vezes for preciso sem duplicar nada.

Teste com `airflow dags test desafio_2 2024-04-01`, que processa março de 2024 (seção 6.d). O verificador roda o DAG **duas vezes** para março e confere os 11 produtos contra o arquivo de origem:

```sh
# D2.2
curl -sS https://raw.githubusercontent.com/labzinho/airflow-orchestration-demo/main/scripts/desafio.py | python3 - 2

```

Output esperado (leva cerca de 1 minuto):
```
Verificando o desafio 2

Banco e job
  ✓ tabela vendas_produto com as colunas pedidas
  ✓ job ~/project/jobs/produtos_mensais.py existe

Código
  ✓ /home/barbosa/project/dags/desafio_2.py existe
  ✓ DAG desafio_2 carregado sem erros
  ✓ agenda mensal por intervalo de dados (CronDataIntervalTimetable)
  ✓ task extrair
  ✓ task transformar
  ✓ task carregar
  ✓ transformar é um SparkSubmitOperator
  ✓ transformar usa o Pool spark
  ✓ o mês chega ao job por template

Execução de março de 2024 (airflow dags test desafio_2 2024-04-01)
  ✓ 1ª execução: DAG run em success
  ✓ 1ª execução: 11 produtos em 2024-03, totais corretos
  ✓ 2ª execução (reprocessamento): DAG run em success
  ✓ 2ª execução (reprocessamento): 11 produtos em 2024-03, totais corretos

Desafio 2 concluído!
```

<details>
<summary>Dicas (abra só se travar)</summary>

- Comece copiando o `pedidos_mensal.py` e o `vendas_mensais.py`: o `extrair` pode ficar igual.
- Teste o job sozinho antes de pôr no DAG, como na seção 5.b: `spark-submit ~/project/jobs/produtos_mensais.py 2024-03`.
- Se a 1ª execução passar e a 2ª falhar com chave duplicada, a carga não é idempotente.

</details>

Solução possível: [`desafios/gabarito/desafio_2.py`](desafios/gabarito/desafio_2.py) e [`desafios/gabarito/produtos_mensais.py`](desafios/gabarito/produtos_mensais.py).

---

# Parte 3 — O tempo no Airflow

## 7. Logical date, data interval, catchup e backfill

### 7.a. Qual mês cada execução processa?

O DAG `pedidos_mensal` roda no dia 1º de cada mês. Mas no dia 1º de março, qual mês deve ser processado? **Fevereiro**, que acabou de terminar: os pedidos de março ainda nem existem. Cada DAG run de um DAG agendado cobre um **data interval** (intervalo de dados), e só pode rodar **depois** que o intervalo termina:

![Linha do tempo: o DAG run do intervalo de fevereiro (logical date 1º de fevereiro) só é disparado em 1º de março, quando o intervalo termina](diagramas/05-data-interval.svg)

| Conceito | No DAG run de fevereiro de 2024 |
|---|---|
| `data_interval_start` | 2024-02-01 00:00 |
| `data_interval_end` | 2024-03-01 00:00 |
| `logical_date` (data lógica, o "nome" do DAG run) | 2024-02-01 00:00 (= início do intervalo) |
| `run_after` (quando ele pode rodar) | 2024-03-01 00:00 (= fim do intervalo) |

Repare que o `run_id` de uma execução agendada ou de backfill usa a data em que ela roda: `backfill__2024-03-01T00:00:00+00:00` é a execução de **fevereiro**.

> **Que data eu passo para a CLI?** Depende do comando. No `airflow backfill create` e no `airflow tasks clear`, as datas são *logical dates*: `--from-date 2024-01-01` começa pelo intervalo de **janeiro**. No `airflow dags test`, no `airflow tasks render` e no `airflow dags trigger`, a data é o momento da execução (`run_after`), e o Airflow usa o intervalo que terminou nela: `2024-04-01` processa **março** (seção 6.c).

> **Atenção à mudança do Airflow 3.** Um `schedule` em texto (`"@monthly"` ou `"0 0 1 * *"`) usa por padrão o `CronTriggerTimetable`, que apenas **dispara** no horário marcado: o intervalo tem duração zero e o `data_interval_start` é o próprio momento do disparo. No Airflow 2 o padrão era o `CronDataIntervalTimetable`, com intervalos. Por isso o `pedidos_mensal` declara o `CronDataIntervalTimetable` explicitamente: com o padrão do Airflow 3, a execução do dia 1º de março processaria **março**.

Confira a agenda declarada:

```sh
# 7.a.1
airflow dags details pedidos_mensal -o plain 2>/dev/null | grep -E '^(timetable_summary|timetable_description|max_active_runs|next_dagrun_run_after) '

```

Output esperado:
```
timetable_summary                0 0 1 * *
timetable_description            At 00:00, on day 1 of the month
max_active_runs                  2
```

### 7.b. Despausando: `catchup=False`

O `start_date` é 1º de janeiro de 2024, mas hoje já estamos bem depois disso. O que acontece ao despausar?

```sh
# 7.b.1
airflow dags unpause pedidos_mensal >/dev/null
sleep 15
aguardar-dag pedidos_mensal

```

Output esperado:
```
[aguardar-dag] DAG pedidos_mensal registrado.
[aguardar-dag] Execucoes de pedidos_mensal:
  manual__2026-11-27T12:24:53.469603+00:00  success
```

Só existe a execução manual criada pelo `airflow dags test` da seção 6.d. O scheduler não criou nenhuma (e o `next_dagrun_run_after` da seção 7.a estava vazio):
- com `catchup=True`, ele criaria **um DAG run para cada intervalo** entre o `start_date` e hoje que ainda não tenha rodado: os 25 meses de uma vez;
- com `catchup=False` (o padrão no Airflow 3), ele agenda apenas o intervalo **mais recente**, e esse intervalo já passou do `end_date` (janeiro de 2026, o último arquivo). Não há nada a fazer automaticamente.

Para processar o histórico de forma controlada, o caminho é o **backfill**.

### 7.c. Backfill: processando o primeiro semestre de 2024

O backfill cria DAG runs para um período de *logical dates* (o início de cada intervalo). Processe de janeiro a junho de 2024 (6 execuções), no máximo duas ao mesmo tempo. Na instância do laboratório, o bloco leva **cerca de 6 minutos**:

```sh
# 7.c.1
airflow backfill create --dag-id pedidos_mensal --from-date 2024-01-01 --to-date 2024-06-01 --max-active-runs 2 2>&1 | grep -c 'Created backfill Dag run'
aguardar-dag pedidos_mensal

```

Output esperado:
```
6
[aguardar-dag] DAG pedidos_mensal registrado.
[aguardar-dag] Execucoes de pedidos_mensal:
  backfill__2024-02-01T00:00:00+00:00  success
  backfill__2024-03-01T00:00:00+00:00  success
  backfill__2024-04-01T00:00:00+00:00  success
  backfill__2024-05-01T00:00:00+00:00  success
  backfill__2024-06-01T00:00:00+00:00  success
  backfill__2024-07-01T00:00:00+00:00  success
  manual__2026-11-27T12:24:53.469603+00:00  success
```

Enquanto ele roda, observe na UI a visão **Grade** do `pedidos_mensal` (ele abre no Gráfico da seção 6.b: tecle `g`). Há duas execuções em andamento, mas só um `transformar` roda por vez. O outro fica em `scheduled`, esperando o slot do Pool `spark`. Ao final, cada coluna é uma execução e cada linha, uma task. As seis colunas com o ícone ↺ são as do backfill, e a última, com ▶, é a execução manual da seção 6.d. Se o painel da esquerda cortar colunas, arraste a divisória entre os dois painéis para a direita:

![Visão Grade do DAG pedidos_mensal após o backfill: sete colunas de execuções, seis de backfill e uma manual, com as três tasks em verde; à direita, a Visão Geral com o gráfico de duração das últimas 7 execuções](images/airflow-06-pedidos-mensal-grid.png)

A ocupação dos Pools fica em **Administração > Pools** (ícone de engrenagem na barra lateral):

![Página de Pools: default_pool com 128 slots e spark com 1 slot e a descrição Jobs submetidos ao cluster Spark do laboratorio](images/airflow-08-pools.png)

Na UI do Spark Master (`http://<IP-PUBLICO>:9090`), cada mês processado aparece como uma aplicação concluída. Dezembro de 2025 aparece duas vezes: o teste manual da seção 5.b e o `airflow dags test` da seção 6.d:

![UI do Spark Master: 1 worker ALIVE com 2 cores e a lista Completed Applications com 8 aplicações FINISHED: vendas_mensais_2024-01 a 2024-06 e duas vezes vendas_mensais_2025-12](images/spark-01-master.png)

 No PostgreSQL, os seis meses do backfill e dezembro de 2025, da seção 6.d:

```sh
# 7.c.2
psql -d ecommerce -c "SELECT ano_mes, count(*) AS ufs, sum(pedidos) AS pedidos, sum(faturamento) AS faturamento FROM vendas_uf GROUP BY ano_mes ORDER BY ano_mes;"

```

Output esperado:
```
 ano_mes | ufs | pedidos | faturamento
---------+-----+---------+-------------
 2024-01 |  20 |    1400 |  1898780.00
 2024-02 |  20 |    1600 |  2186670.00
 2024-03 |  20 |    2000 |  2702640.00
 2024-04 |  20 |    2000 |  2665070.00
 2024-05 |  20 |    2400 |  3190040.00
 2024-06 |  20 |    2000 |  2703000.00
 2025-12 |  20 |    3600 |  4790540.00
(7 rows)
```

E no datalake, uma partição por mês em cada camada:

```sh
# 7.c.3
ls ~/project/datalake/raw/pedidos ~/project/datalake/curated/vendas_uf

```

Output esperado:
```
/home/barbosa/project/datalake/curated/vendas_uf:
ano_mes=2024-01
ano_mes=2024-02
ano_mes=2024-03
ano_mes=2024-04
ano_mes=2024-05
ano_mes=2024-06
ano_mes=2025-12

/home/barbosa/project/datalake/raw/pedidos:
ano_mes=2024-01
ano_mes=2024-02
ano_mes=2024-03
ano_mes=2024-04
ano_mes=2024-05
ano_mes=2024-06
ano_mes=2025-12
```

### 7.d. Reprocessamento e idempotência: `airflow tasks clear`

Suponha que o arquivo de março de 2024 tenha sido corrigido na origem. Para reprocessar o mês, **limpe** (*clear*) as task instances daquele DAG run: o Airflow as devolve ao estado inicial e o scheduler as executa de novo. O `clear` seleciona as execuções pela *logical date*, o início do intervalo de março:

```sh
# 7.d.1
airflow tasks clear pedidos_mensal --start-date 2024-03-01 --end-date 2024-03-01 --yes 2>&1 | grep -E 'pedidos_mensal'
aguardar-dag pedidos_mensal

```

Output esperado:
```
[aguardar-dag] DAG pedidos_mensal registrado.
[aguardar-dag] Execucoes de pedidos_mensal:
  backfill__2024-02-01T00:00:00+00:00  success
  backfill__2024-03-01T00:00:00+00:00  success
  backfill__2024-04-01T00:00:00+00:00  success
  backfill__2024-05-01T00:00:00+00:00  success
  backfill__2024-06-01T00:00:00+00:00  success
  backfill__2024-07-01T00:00:00+00:00  success
  manual__2026-11-27T12:24:53.469603+00:00  success
```

Depois do reprocessamento, março continua com 20 UFs e o mesmo total: nada foi duplicado.

```sh
# 7.d.2
psql -d ecommerce -c "SELECT ano_mes, count(*) AS ufs, sum(pedidos) AS pedidos, sum(faturamento) AS faturamento FROM vendas_uf WHERE ano_mes = '2024-03' GROUP BY ano_mes;"

```

Output esperado:
```
 ano_mes | ufs | pedidos | faturamento
---------+-----+---------+-------------
 2024-03 |  20 |    2000 |  2702640.00
(1 row)
```

Na UI, na Grade do `pedidos_mensal`, clique no quadrado da linha `carregar` na terceira coluna (execução `backfill__2024-04-01...`, que processa março). A aba **XCom** dessa task instance mostra o dicionário devolvido pela função, e o campo **Número de tentativas** mostra que ela rodou duas vezes:

![Aba XCom da task carregar do DAG pedidos_mensal: return_value com ufs 20, ano_mes 2024-03 e faturamento 2702640; no cabeçalho, número de tentativas 2](images/airflow-07-carregar-xcom.png)

Isso só funciona porque **cada etapa é idempotente**: o `extrair` sobrescreve o arquivo na camada *raw*, o Spark sobrescreve só a partição do mês e o `carregar` apaga e reinsere o mês numa única transação. Se o `carregar` fizesse só `INSERT`, cada reprocessamento duplicaria o faturamento do mês. Num orquestrador, **toda task deve poder rodar de novo com segurança**: retries, backfills e clears fazem isso o tempo todo.

---

## Desafio 3: o DAG herdado

Você herdou um DAG que grava, por dia, o número de pedidos e o faturamento na tabela `vendas_dia`. Em produção ele "funcionava": rodava todo dia e processava o dia anterior. Agora o time precisa da **primeira semana de março de 2024**, e o DAG não serve para reprocessar nada.

Crie a tabela e o DAG como estão:

```sh
# D3.1
psql -d ecommerce -c "CREATE TABLE vendas_dia (dia date NOT NULL, pedidos int NOT NULL, faturamento numeric(14,2) NOT NULL);"

```

```sh
# D3.2
cat > ~/project/dags/desafio_3.py <<'EOF'
"""Vendas por dia: grava no PostgreSQL o total de pedidos e o faturamento de cada dia."""
import csv
import gzip
from datetime import datetime, timedelta

from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import dag, task


@dag(
    schedule="@daily",
    start_date=datetime(2024, 3, 1),
    end_date=datetime(2024, 3, 31),
    catchup=False,
    tags=["desafio"],
)
def desafio_3():

    @task
    def carregar_dia():
        dia = (datetime.now() - timedelta(days=1)).date()          # ontem
        arquivo = f"/opt/lab-dados/pedidos/pedidos-{dia:%Y-%m}.csv.gz"
        pedidos, faturamento = 0, 0.0
        with gzip.open(arquivo, "rt") as f:
            for linha in csv.DictReader(f, delimiter=";"):
                if linha["DATA_CRIACAO"].startswith(dia.isoformat()):
                    pedidos += 1
                    faturamento += float(linha["VALOR_UNITARIO"]) * int(linha["QUANTIDADE"])

        hook = PostgresHook(postgres_conn_id="postgres_ecommerce")
        hook.run("INSERT INTO vendas_dia (dia, pedidos, faturamento) VALUES (%s, %s, %s)",
                 parameters=(dia, pedidos, round(faturamento, 2)))
        print(f"[desafio_3] {dia}: {pedidos} pedidos, R$ {faturamento:.2f}")

    carregar_dia()


desafio_3()
EOF

```

**O que fazer:**
1. Espere o DAG aparecer (`aguardar-dag desafio_3`), despause-o e tente processar de 1 a 7 de março de 2024 com um backfill (seção 7.c). Leia o log da task que falhou: o erro conta o que está errado.
2. Corrija o DAG. O dia processado precisa vir da **execução**, e rodar o mesmo dia duas vezes não pode duplicar a linha.
3. Processe de 1 a 7 de março de 2024. No fim, `vendas_dia` deve ter **um registro por dia**, só desses sete dias.

O verificador confere os sete dias contra o arquivo de origem e, em seguida, **limpa e reexecuta o período inteiro** com `airflow tasks clear`: se a carga não for idempotente, os dias aparecem duplicados.

```sh
# D3.3
curl -sS https://raw.githubusercontent.com/labzinho/airflow-orchestration-demo/main/scripts/desafio.py | python3 - 3

```

Output esperado:
```
Verificando o desafio 3

Código
  ✓ /home/barbosa/project/dags/desafio_3.py existe
  ✓ DAG desafio_3 carregado sem erros
  ✓ o dia não vem do relógio (now/today)

Resultado do backfill
  ✓ vendas_dia: 7 dias (2024-03-01 a 2024-03-07), um registro por dia, totais corretos

Reprocessamento (o verificador limpa e reexecuta todo o período)
  · execuções limpas; aguardando o Airflow reprocessar...
  ✓ reprocessamento terminou em success
  ✓ 7 task instances reexecutadas depois da limpeza
  ✓ depois do reprocessamento: 7 dias (2024-03-01 a 2024-03-07), um registro por dia, totais corretos

Desafio 3 concluído!
```

<details>
<summary>Dicas (abra só se travar)</summary>

- Qual arquivo o DAG tentou abrir? De que mês ele é?
- No Airflow 3, `schedule="@daily"` é um `CronTriggerTimetable`: a execução não tem um intervalo de dados (seção 7.a). Escolha entre um `CronDataIntervalTimetable` e a `logical_date`, e confira qual dia cada execução processa.
- As execuções que falharam podem ser refeitas com `airflow tasks clear` ou com `--reprocess-behavior failed` no backfill.
- Se sobrar no banco alguma linha de uma tentativa errada, apague-a com um `DELETE`.

</details>

Solução possível: [`desafios/gabarito/desafio_3.py`](desafios/gabarito/desafio_3.py).

---

# Parte 4 — Resiliência

## 8. Retries, callbacks e trigger rules

### 8.a. Um DAG que falha de propósito

O DAG `instavel` simula quatro situações comuns:
- `consultar_api`: uma API que falha nas duas primeiras tentativas (falha transitória, resolvida com **retries**);
- `validar_arquivo`: uma falha definitiva (arquivo inexistente), sem retries e com um **callback** de falha que registra um alerta;
- `limpar`: uma limpeza que precisa rodar **mesmo que as anteriores falhem** (**trigger rule** `all_done`);
- `vigia`: uma task que só roda **se alguma anterior falhar** (`one_failed`) e falha de propósito, para que o DAG run termine como `failed` (a seção 8.b explica por que ela é necessária).

```sh
# 8.a.1
cat > ~/project/dags/instavel.py <<'EOF'
from datetime import datetime, timedelta

from airflow.sdk import dag, task

ALERTAS = "/home/barbosa/project/alertas.log"


def registrar_falha(context):
    """Callback: chamado pelo Airflow quando a task falha de vez (sem retries restantes)."""
    ti = context["ti"]
    with open(ALERTAS, "a") as arquivo:
        arquivo.write(f"[ALERTA] {ti.dag_id}.{ti.task_id} falhou na tentativa {ti.try_number}: "
                      f"{context['exception']}\n")


@dag(
    schedule=None,
    start_date=datetime(2024, 1, 1),
    catchup=False,
    default_args={"retries": 2, "retry_delay": timedelta(seconds=5)},
    tags=["lab"],
)
def instavel():

    @task
    def consultar_api(ti=None):
        if ti.try_number < 3:
            raise ConnectionError(f"Tentativa {ti.try_number}: API de frete indisponivel")
        print(f"Tentativa {ti.try_number}: API respondeu")

    @task(retries=0, on_failure_callback=registrar_falha)
    def validar_arquivo():
        raise FileNotFoundError("pedidos-2030-01.csv.gz nao encontrado na origem")

    @task(trigger_rule="all_done")
    def limpar():
        print("Limpeza executada (trigger_rule=all_done: roda mesmo com falhas antes)")

    @task(trigger_rule="one_failed", retries=0)
    def vigia():
        raise RuntimeError("Uma task anterior falhou: o DAG run precisa terminar como failed")

    etapas = [consultar_api(), validar_arquivo()]
    etapas >> limpar()
    etapas >> vigia()


instavel()
EOF

```

### 8.b. Executando

```sh
# 8.b.1
aguardar-dag instavel >/dev/null
airflow dags unpause instavel >/dev/null
airflow dags trigger instavel >/dev/null
aguardar-dag instavel

```

Output esperado:
```
[aguardar-dag] DAG instavel registrado.
[aguardar-dag] Execucoes de instavel:
  manual__2026-11-27T12:27:58.620479+00:00  failed
```

O DAG run terminou como `failed`. Por task:

```sh
# 8.b.2
RUN_ID=$(airflow dags list-runs instavel -o json | jq -r '.[0].run_id')
airflow tasks states-for-dag-run instavel "$RUN_ID" -o json | jq -r '.[] | "\(.task_id): \(if (.state // "") == "" then "sem estado" else .state end)"' | sort

```

Output esperado:
```
consultar_api: success
limpar: success
validar_arquivo: failed
vigia: failed
```

Na UI, abra o `instavel` e clique na execução (a barra vermelha). A UI está na Grade desde a seção 7.c: tecle `g` para a visão **Gráfico**, onde as tasks `validar_arquivo` e `vigia` aparecem em vermelho:

![Visão Gráfico da execução do DAG instavel: validar_arquivo e vigia em failed, consultar_api e limpar em success, e a execução marcada como Falha no painel da direita](images/airflow-09-instavel-graph.png)

Por que a `vigia` é necessária? O estado final de um DAG run é decidido pelas **tasks finais** (as folhas do grafo). Sem a `vigia`, a única folha seria a `limpar`, que roda com `all_done` e termina com sucesso, e o DAG run ficaria `success` mesmo com `validar_arquivo` em `failed`. Quem olhasse só a lista de execuções acharia que estava tudo bem. A `vigia` (`one_failed`) só roda quando algo falhou, e a falha dela leva o DAG run para `failed`. Esse padrão aparece na documentação do Airflow justamente para DAGs com tasks de limpeza `all_done`.

### 8.c. As tentativas de `consultar_api`

Cada tentativa tem o seu próprio arquivo de log. Entre uma e outra, a task ficou no estado `up_for_retry` durante o `retry_delay`:

```sh
# 8.c.1
ls $AIRFLOW_HOME/logs/dag_id=instavel/run_id=$RUN_ID/task_id=consultar_api/
cat $AIRFLOW_HOME/logs/dag_id=instavel/run_id=$RUN_ID/task_id=consultar_api/attempt=*.log | grep -oE 'Tentativa [0-9]: [^"]*' | sort -u

```

Output esperado:
```
attempt=1.log
attempt=2.log
attempt=3.log
Tentativa 1: API de frete indisponivel
Tentativa 2: API de frete indisponivel
Tentativa 3: API respondeu
```

### 8.d. O callback de falha

```sh
# 8.d.1
cat ~/project/alertas.log

```

Output esperado:
```
[ALERTA] instavel.validar_arquivo falhou na tentativa 1: pedidos-2030-01.csv.gz nao encontrado na origem
```

Em produção, o callback enviaria uma mensagem ao Slack, abriria um chamado ou dispararia um e-mail. Um callback no nível do DAG (`on_failure_callback` no `@dag`) também é comum para avisar que o pipeline inteiro falhou.

As *trigger rules* mais usadas:

| Trigger rule | A task roda quando... |
|---|---|
| `all_success` (padrão) | todas as tasks anteriores terminaram com sucesso |
| `all_done` | todas as anteriores terminaram, com qualquer resultado |
| `all_failed` | todas as anteriores falharam |
| `one_failed` | pelo menos uma anterior falhou (útil para alertas) |
| `none_failed` | nenhuma anterior falhou (as puladas, `skipped`, não contam como falha) |

![Ciclo de vida de uma task instance: scheduled, queued, running e os estados finais success e failed, com os desvios up_for_retry, deferred e skipped](diagramas/06-ciclo-de-vida-task.svg)

## 9. Sensores deferrable e o Triggerer

### 9.a. Esperando o arquivo chegar

Na prática, o arquivo do mês nem sempre está disponível na hora agendada. Um **sensor** é uma task que espera uma condição: um arquivo, uma partição, uma linha numa tabela, outro DAG. O DAG `pedidos_landing` espera um arquivo de pedidos chegar na pasta *landing* e então o processa:

```sh
# 9.a.1
cat > ~/project/dags/pedidos_landing.py <<'EOF'
import glob
import gzip
import os
import shutil
from datetime import datetime

from airflow.providers.standard.sensors.filesystem import FileSensor
from airflow.sdk import dag, task

LANDING = "/home/barbosa/project/datalake/landing"


@dag(schedule=None, start_date=datetime(2024, 1, 1), catchup=False, tags=["ecommerce"])
def pedidos_landing():

    esperar_arquivo = FileSensor(
        task_id="esperar_arquivo",
        filepath=f"{LANDING}/pedidos-*.csv.gz",
        poke_interval=10,              # verifica a cada 10 s
        timeout=3600,                  # desiste depois de 1 h
        deferrable=True,               # espera no Triggerer, sem ocupar um slot de execucao
    )

    @task
    def processar():
        for arquivo in sorted(glob.glob(f"{LANDING}/pedidos-*.csv.gz")):
            with gzip.open(arquivo, "rt") as f:
                pedidos = sum(1 for _ in f) - 1          # menos o cabecalho
            destino = os.path.join(LANDING, "processados", os.path.basename(arquivo))
            os.makedirs(os.path.dirname(destino), exist_ok=True)
            shutil.move(arquivo, destino)
            print(f"{os.path.basename(arquivo)}: {pedidos} pedidos (movido para processados/)")

    esperar_arquivo >> processar()


pedidos_landing()
EOF
mkdir -p ~/project/datalake/landing

```

Dispare o DAG. Como a pasta *landing* está vazia, o sensor fica esperando:

```sh
# 9.a.2
aguardar-dag pedidos_landing >/dev/null
airflow dags unpause pedidos_landing >/dev/null
airflow dags trigger pedidos_landing >/dev/null
sleep 20
RUN_ID=$(airflow dags list-runs pedidos_landing -o json | jq -r '.[0].run_id')
airflow tasks states-for-dag-run pedidos_landing "$RUN_ID" -o json | jq -r '.[] | "\(.task_id): \(if (.state // "") == "" then "sem estado" else .state end)"' | sort

```

Output esperado:
```
esperar_arquivo: deferred
processar: sem estado
```

### 9.b. O estado `deferred`

Um sensor comum (*poke*) ocupa um slot do executor o tempo todo, acordando a cada `poke_interval` só para verificar a condição. Com dezenas de sensores esperando horas, o executor fica cheio de tasks que não fazem nada. Com `deferrable=True`, a task **se suspende** (estado `deferred`) e entrega a espera ao **Triggerer**, que vigia milhares de condições num único processo assíncrono. Quando a condição é satisfeita, a task volta para a fila e continua.

O Triggerer registra no log, uma vez por minuto, quantas esperas está acompanhando. O bloco espera um minuto para pegar um registro feito depois que o sensor se suspendeu:

```sh
# 9.b.1
sleep 65
grep 'triggers currently running' /var/log/lab/triggerer.log | tail -1

```

Output esperado:
```
2026-11-29T23:59:15.580220Z [info     ] 1 triggers currently running   [airflow.jobs.triggerer_job_runner] loc=triggerer_job_runner.py:1179
```

A espera é a do `esperar_arquivo`: o sensor não ocupa nenhum slot de execução, só uma entrada na lista do Triggerer.

E se o Triggerer estiver fora do ar? Pare o serviço e coloque o arquivo de julho de 2024 na *landing*:

```sh
# 9.b.2
svc-stop triggerer
cp /opt/lab-dados/pedidos/pedidos-2024-07.csv.gz ~/project/datalake/landing/
sleep 30
airflow tasks states-for-dag-run pedidos_landing "$RUN_ID" -o json | jq -r '.[] | "\(.task_id): \(if (.state // "") == "" then "sem estado" else .state end)"' | sort

```

Output esperado:
```
[triggerer] Parado (PID 521).
esperar_arquivo: deferred
processar: sem estado
```

O arquivo chegou, mas ninguém está vigiando: a task continua `deferred`. Religue o Triggerer:

```sh
# 9.b.3
svc-start triggerer
aguardar-dag pedidos_landing
airflow tasks states-for-dag-run pedidos_landing "$RUN_ID" -o json | jq -r '.[] | "\(.task_id): \(if (.state // "") == "" then "sem estado" else .state end)"' | sort
jq -r 'select(.logger == "task.stdout") | .event' $AIRFLOW_HOME/logs/dag_id=pedidos_landing/run_id=$RUN_ID/task_id=processar/attempt=1.log

```

Output esperado:
```
[triggerer] Iniciado (PID 6750, log: /var/log/lab/triggerer.log).
[aguardar-dag] DAG pedidos_landing registrado.
[aguardar-dag] Execucoes de pedidos_landing:
  manual__2026-11-27T12:28:38.892837+00:00  success
esperar_arquivo: success
processar: success
pedidos-2024-07.csv.gz: 2000 pedidos (movido para processados/)
```

Quando o Triggerer voltou, ele retomou a espera, encontrou o arquivo e devolveu a task ao scheduler. A espera não se perdeu porque o estado da task estava no banco de metadados, e não na memória de um processo. Esse é o princípio de todo o Airflow.

---

## Desafio 4: o arquivo do parceiro

Uma transportadora parceira deposita, quando quer, um arquivo de fretes em `~/project/datalake/parceiro/frete-AAAA-MM.csv` (colunas separadas por `;`, com cabeçalho). Para carregá-lo, é preciso consultar uma API da transportadora, que é instável. E, às vezes, o arquivo chega vazio.

A API é simulada por esta função, que falha nas duas primeiras tentativas. Copie-a para o seu DAG e chame-a na task de carga:

```python
def consultar_api_frete(ti):
    """API do parceiro (simulada): falha nas duas primeiras tentativas."""
    if ti.try_number < 3:
        raise ConnectionError(f"Tentativa {ti.try_number}: API de frete indisponivel")
```

**O que entregar:** o DAG `desafio_4` em `~/project/dags/desafio_4.py`, sem agenda e com:
- `esperar_arquivo`: espera um `frete-*.csv` na pasta **sem ocupar um slot de execução** enquanto espera, verificando a cada 10 s e desistindo depois de 10 minutos;
- `carregar_frete`: lê o arquivo e imprime quantas linhas de dados ele tem.
  - Se o arquivo não tiver nenhuma linha de dados, a task **falha de vez, sem novas tentativas**: tentar de novo não muda o arquivo.
  - Se tiver, ela chama `consultar_api_frete(ti)` e precisa **sobreviver às falhas da API**: até 3 novas tentativas, com intervalo de 5 s crescendo exponencialmente.
- `arquivar`: move o arquivo para `~/project/datalake/parceiro/processados/`, **qualquer que seja** o resultado da carga;
- quando a carga falhar, o **DAG run termina como `failed`** e grava em `~/project/alertas.log` uma linha com `desafio_4`, por um callback no nível do DAG.

O verificador dispara o DAG duas vezes e faz o papel da transportadora: na primeira, grava um arquivo com 3 linhas; na segunda, um arquivo só com o cabeçalho.

```sh
# D4.1
curl -sS https://raw.githubusercontent.com/labzinho/airflow-orchestration-demo/main/scripts/desafio.py | python3 - 4

```

Output esperado (leva cerca de 1 minuto):
```
Verificando o desafio 4

Código
  ✓ /home/barbosa/project/dags/desafio_4.py existe
  ✓ DAG desafio_4 carregado sem erros
  ✓ task esperar_arquivo
  ✓ esperar_arquivo é um FileSensor deferrable
  ✓ task carregar_frete
  ✓ carregar_frete com 3 retries e backoff exponencial
  ✓ arquivar com trigger_rule all_done
  ✓ callback de falha no nível do DAG

Cenário 1: o arquivo chega e a API falha duas vezes
  ✓ sem arquivo, o sensor fica em deferred
  · frete-2024-03.csv gravado com 3 linhas; aguardando o DAG run...
  ✓ DAG run em success
  ✓ carregar_frete passou na 3ª tentativa
  ✓ o arquivo foi arquivado

Cenário 2: o arquivo chega vazio
  · frete-2024-04.csv gravado só com o cabeçalho; aguardando o DAG run...
  ✓ DAG run em failed
  ✓ carregar_frete falhou sem novas tentativas
  ✓ alerta registrado em ~/project/alertas.log
  ✓ arquivar rodou mesmo com a falha

Desafio 4 concluído!
```

<details>
<summary>Dicas (abra só se travar)</summary>

- Para falhar sem gastar as novas tentativas: `from airflow.sdk.exceptions import AirflowFailException`.
- O intervalo crescente é o parâmetro `retry_exponential_backoff=True` da task.
- O callback do DAG vai no `@dag(on_failure_callback=...)`, e recebe o `context` com o `dag_run`.
- Se, com o arquivo vazio, o DAG run terminar em `success`, reveja a seção 8.b: quem decide o estado do DAG run são as **folhas**.

</details>

Solução possível: [`desafios/gabarito/desafio_4.py`](desafios/gabarito/desafio_4.py).

---

# Parte 5 — Pipelines encadeados por dados

## 10. Assets, Dynamic Task Mapping e branching

### 10.a. Agendar por dados, não por horário

O relatório de vendas depende da tabela `vendas_uf`. Agendá-lo para "dia 1º às 3h" seria apostar que o `pedidos_mensal` terminou até lá. Com **Assets**, o relatório é agendado **pela atualização dos dados**: a task `carregar` declara `outlets=[VENDAS_UF]`; o DAG consumidor declara `schedule=[VENDAS_UF]` e roda sempre que o Asset é atualizado.

![Assets: a task carregar do pedidos_mensal atualiza o Asset ecommerce.vendas_uf, e cada atualização dispara um DAG run do relatorio_vendas](diagramas/07-assets.svg)

O relatório compara o faturamento do mês com uma meta, guardada numa **Variable** (configuração que pode mudar sem alterar o código do DAG):

```sh
# 10.a.1
airflow variables set meta_faturamento_mensal 3000000
airflow variables get meta_faturamento_mensal

```

Output esperado:
```
Variable meta_faturamento_mensal created
3000000
```

### 10.b. O DAG `relatorio_vendas`

```sh
# 10.b.1
cat > ~/project/dags/relatorio_vendas.py <<'EOF'
import os
from datetime import datetime

from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import Asset, Variable, dag, task

VENDAS_UF = Asset("ecommerce.vendas_uf")
RELATORIOS = "/home/barbosa/project/relatorios"


@dag(schedule=[VENDAS_UF], start_date=datetime(2024, 1, 1), catchup=False, tags=["ecommerce"])
def relatorio_vendas():

    @task
    def mes_carregado(triggering_asset_events=None):
        # o extra gravado pela task 'carregar' do pedidos_mensal diz qual mes foi atualizado
        eventos = triggering_asset_events[VENDAS_UF]
        ano_mes = eventos[-1].extra["ano_mes"]
        print(f"{len(eventos)} evento(s) do Asset; mes mais recente: {ano_mes}")
        return ano_mes

    @task
    def maiores_ufs(ano_mes: str):
        hook = PostgresHook(postgres_conn_id="postgres_ecommerce")
        ufs = hook.get_records(
            "SELECT uf FROM vendas_uf WHERE ano_mes = %s ORDER BY faturamento DESC LIMIT 3", parameters=(ano_mes,))
        return [{"ano_mes": ano_mes, "uf": uf} for (uf,) in ufs]

    @task
    def relatorio_uf(item: dict):
        hook = PostgresHook(postgres_conn_id="postgres_ecommerce")
        pedidos, clientes, faturamento = hook.get_first(
            "SELECT pedidos, clientes, faturamento FROM vendas_uf WHERE ano_mes = %s AND uf = %s",
            parameters=(item["ano_mes"], item["uf"]))
        os.makedirs(f"{RELATORIOS}/{item['ano_mes']}", exist_ok=True)
        with open(f"{RELATORIOS}/{item['ano_mes']}/{item['uf']}.txt", "w") as f:
            f.write(f"{item['uf']} em {item['ano_mes']}: {pedidos} pedidos, {clientes} clientes, R$ {faturamento}\n")
        print(f"Relatorio de {item['uf']} gravado")

    @task.branch
    def avaliar_meta(ano_mes: str):
        meta = float(Variable.get("meta_faturamento_mensal"))
        hook = PostgresHook(postgres_conn_id="postgres_ecommerce")
        (total,) = hook.get_first("SELECT sum(faturamento) FROM vendas_uf WHERE ano_mes = %s", parameters=(ano_mes,))
        print(f"{ano_mes}: faturamento {total} / meta {meta:.2f}")
        return "comemorar" if float(total) >= meta else "alertar"   # task_id do caminho escolhido

    @task
    def comemorar():
        print("Meta batida!")

    @task
    def alertar():
        print("Meta NAO atingida: avisar o time comercial")

    mes = mes_carregado()
    relatorio_uf.expand(item=maiores_ufs(mes))       # uma task instance por UF (Dynamic Task Mapping)
    avaliar_meta(mes) >> [comemorar(), alertar()]


relatorio_vendas()
EOF

```

Três recursos novos:

| Recurso | Onde | O que faz |
|---|---|---|
| **Asset como agenda** | `schedule=[VENDAS_UF]` e `triggering_asset_events` | O DAG roda a cada atualização do Asset e recebe os eventos, com o `extra` gravado pelo produtor (`{"ano_mes": "2024-07"}`) |
| **Dynamic Task Mapping** | `relatorio_uf.expand(item=...)` | O número de task instances de `relatorio_uf` só é conhecido na execução: uma para cada item da lista devolvida por `maiores_ufs` |
| **Branching** | `@task.branch` | A task devolve o `task_id` do caminho a seguir; as outras tasks a jusante ficam `skipped` |

### 10.c. Julho de 2024: o pipeline dispara o relatório

Despause o relatório e processe julho de 2024 no `pedidos_mensal`. Repare que você **não dispara** o `relatorio_vendas`:

```sh
# 10.c.1
aguardar-dag relatorio_vendas >/dev/null
airflow dags unpause relatorio_vendas >/dev/null
airflow backfill create --dag-id pedidos_mensal --from-date 2024-07-01 --to-date 2024-07-01 2>&1 | grep -c 'Created backfill Dag run'
aguardar-dag pedidos_mensal >/dev/null
sleep 10
aguardar-dag relatorio_vendas

```

Output esperado:
```
1
[aguardar-dag] DAG relatorio_vendas registrado.
[aguardar-dag] Execucoes de relatorio_vendas:
  asset_triggered__2026-11-27T12:30:21.840274+00:00_cjsU935S  success
```

O estado de cada task do relatório:

```sh
# 10.c.2
RUN_ID=$(airflow dags list-runs relatorio_vendas -o json | jq -r '.[0].run_id')
airflow tasks states-for-dag-run relatorio_vendas "$RUN_ID" -o json | jq -r '.[] | "\(.task_id)\(if .map_index != "" then "[\(.map_index)]" else "" end): \(if (.state // "") == "" then "sem estado" else .state end)"' | sort
cat ~/project/relatorios/2024-07/*.txt

```

Output esperado:
```
alertar: success
avaliar_meta: success
comemorar: skipped
maiores_ufs: success
mes_carregado: success
relatorio_uf[0]: success
relatorio_uf[1]: success
relatorio_uf[2]: success
ES em 2024-07: 199 pedidos, 199 clientes, R$ 271450.00
MG em 2024-07: 192 pedidos, 190 clientes, R$ 266910.00
SP em 2024-07: 212 pedidos, 212 clientes, R$ 275240.00
```

- `relatorio_uf` virou **três** task instances (`[0]`, `[1]`, `[2]`), uma para cada UF da lista. Na visão **Gráfico**, elas aparecem como um único nó `relatorio_uf [3]`; na lista de task instances, com o **Índice do Mapa** de cada uma.
- Em julho de 2024 o faturamento ficou abaixo da meta de R$ 3 milhões: o branch escolheu `alertar` e `comemorar` ficou `skipped`.

Na UI, abra o `relatorio_vendas` e clique na execução de julho, a única até agora. A UI continua na visão **Gráfico** desde a seção 8.b:

![Visão Gráfico da execução do relatorio_vendas disparada pelo Asset: mes_carregado, maiores_ufs, relatorio_uf [3], avaliar_meta e alertar em success, e comemorar em skipped (rosa)](images/airflow-10-relatorio-vendas-graph.png)

### 10.d. Novembro de 2024: a Black Friday

```sh
# 10.d.1
airflow backfill create --dag-id pedidos_mensal --from-date 2024-11-01 --to-date 2024-11-01 2>&1 | grep -c 'Created backfill Dag run'
aguardar-dag pedidos_mensal >/dev/null
sleep 10
aguardar-dag relatorio_vendas >/dev/null
RUN_ID=$(airflow dags list-runs relatorio_vendas -o json | jq -r 'sort_by(.run_after) | .[-1].run_id')
airflow tasks states-for-dag-run relatorio_vendas "$RUN_ID" -o json | jq -r '.[] | select(.task_id | test("meta|comemorar|alertar")) | "\(.task_id): \(if (.state // "") == "" then "sem estado" else .state end)"' | sort
jq -r 'select(.logger == "task.stdout") | .event' $AIRFLOW_HOME/logs/dag_id=relatorio_vendas/run_id=$RUN_ID/task_id=avaliar_meta/attempt=1.log

```

Output esperado:
```
1
alertar: skipped
avaliar_meta: success
comemorar: success
2024-11: faturamento 4920320.00 / meta 3000000.00
```

Com R$ 4,9 milhões em novembro, o branch seguiu para `comemorar`. O Asset e quem depende dele:

```sh
# 10.d.2
airflow assets list

```

Output esperado:
```
name                | uri                 | group | extra
====================+=====================+=======+======
ecommerce.vendas_uf | ecommerce.vendas_uf | asset | {}
```

Na UI, abra o menu **Assets** e clique em `ecommerce.vendas_uf`. A página mostra o grafo produtor → Asset → consumidor e a lista de eventos de atualização, cada um com o `extra` gravado pelo `carregar` e o DAG run que ele disparou:

![Página do Asset ecommerce.vendas_uf: grafo pedidos_mensal → ecommerce.vendas_uf → relatorio_vendas e, à direita, os Eventos de Asset com ano_mes 2024-11 e 2024-07 e o link para a execução do relatorio_vendas que cada um disparou](images/airflow-11-asset.png)

## 11. Boas práticas

**O código de topo do arquivo roda o tempo todo.** O DAG Processor executa cada arquivo da pasta de DAGs a cada poucos segundos. Uma consulta a banco, uma chamada de API ou um `import` pesado fora das tasks deixa o parsing lento e sobrecarrega os sistemas consultados. Tudo o que é trabalho vai **dentro** das tasks. O tempo de parsing de cada arquivo:

```sh
# 11.1
airflow dags report

```

Output esperado:
```
file                | duration       | dag_num | task_num | dags
====================+================+=========+==========+=================
pedidos_mensal.py   | 0:00:00.133828 | 1       | 3        | pedidos_mensal
relatorio_vendas.py | 0:00:00.036208 | 1       | 6        | relatorio_vendas
pedidos_landing.py  | 0:00:00.002686 | 1       | 2        | pedidos_landing
instavel.py         | 0:00:00.002161 | 1       | 4        | instavel
ola_airflow.py      | 0:00:00.001546 | 1       | 2        | ola_airflow
```

**Tasks idempotentes e atômicas.** Rodar a mesma task duas vezes para o mesmo intervalo deve dar o mesmo resultado (seção 7.d). Grave por partição ou com `DELETE` + `INSERT` numa transação, nunca só com `INSERT`.

**O intervalo vem do Airflow.** Use `data_interval_start` / `data_interval_end` (ou `ds`, `logical_date`) em vez de `datetime.now()`. Com `now()`, um backfill de março de 2024 processaria o mês corrente.

**O Airflow orquestra; quem processa são outros sistemas.** Volume de dados vai para o Spark, para o banco, para o data warehouse. As tasks Python do Airflow devem fazer trabalho leve. O **XCom** é para metadados pequenos (um mês, uma contagem, um caminho), nunca para o conteúdo de um DataFrame.

**Configuração fora do código.** Endereços e credenciais em **Connections**; parâmetros de negócio em **Variables**; limites de recursos compartilhados em **Pools**.

**Teste antes de agendar.** `airflow dags list-import-errors` para erros de sintaxe, `airflow tasks render` para templates e `airflow dags test` para o fluxo completo.

---

## Desafio 5: destaques por UF

O marketing quer, a cada mês carregado, a lista das UFs que passaram de um faturamento mínimo. O limite é deles: precisa poder mudar sem alterar o código.

**O que entregar:**
- a Variable `limite_destaque_uf`, com o valor `250000`;
- o DAG `desafio_5` em `~/project/dags/desafio_5.py`, disparado **por cada atualização** do Asset `ecommerce.vendas_uf`, com:
  - `ufs_em_destaque`: as UFs do mês com faturamento maior ou igual ao limite (o mês vem do `extra` do evento, como no `relatorio_vendas`);
  - `ha_destaques`: um **branch** que segue para `publicar_destaque` se houver alguma UF, ou para `sem_destaques` se não houver;
  - `publicar_destaque`: **uma task instance por UF**, cada uma gravando `~/project/relatorios/destaques/<ano_mes>/<UF>.txt`;
  - `consolidar`: roda **nos dois caminhos** e atualiza o Asset `ecommerce.destaques_uf`, com o extra `{"ano_mes": ..., "ufs": <quantidade de UFs>}`.

O verificador emite eventos do Asset `ecommerce.vendas_uf` para novembro de 2024, como faria o `pedidos_mensal`: um com o seu limite e outro com um limite que nenhuma UF atinge. Depois, ele restaura o seu valor. O `relatorio_vendas` também roda a cada evento, porque também depende do Asset.

```sh
# D5.1
curl -sS https://raw.githubusercontent.com/labzinho/airflow-orchestration-demo/main/scripts/desafio.py | python3 - 5

```

Output esperado:
```
Verificando o desafio 5

Código
  ✓ /home/barbosa/project/dags/desafio_5.py existe
  ✓ DAG desafio_5 carregado sem erros
  ✓ agendado pelo Asset ecommerce.vendas_uf
  ✓ task ufs_em_destaque
  ✓ task ha_destaques
  ✓ task publicar_destaque
  ✓ task sem_destaques
  ✓ task consolidar
  ✓ consolidar atualiza o Asset ecommerce.destaques_uf
  ✓ Variable limite_destaque_uf = 250000

Cenário 1: novembro de 2024 com o limite de R$ 250000
  · evento de ecommerce.vendas_uf emitido (ano_mes=2024-11); aguardando o desafio_5...
  ✓ o evento disparou o desafio_5, em success
  ✓ publicar_destaque mapeada em 5 task instances (DF, ES, MG, RJ, SP)
  ✓ um arquivo por UF em ~/project/relatorios/destaques/2024-11
  ✓ sem_destaques ficou skipped
  ✓ consolidar rodou
  ✓ ecommerce.destaques_uf atualizado por esta execução, extra {ano_mes: 2024-11, ufs: 5}

Cenário 2: o mesmo mês com um limite que nenhuma UF atinge
  · limite temporário de R$ 1 bilhão; evento emitido; aguardando o desafio_5...
  · limite_destaque_uf restaurado para 250000
  ✓ desafio_5 em success
  ✓ sem_destaques rodou
  ✓ consolidar rodou
  ✓ ecommerce.destaques_uf atualizado por esta execução, extra {ano_mes: 2024-11, ufs: 0}

Desafio 5 concluído!
```

<details>
<summary>Dicas (abra só se travar)</summary>

- O branch pode devolver o `task_id` de uma task mapeada (`publicar_destaque`).
- Depois de um branch, uma das entradas da junção fica `skipped`. Com a regra padrão (`all_success`), a junção também seria pulada: veja as **trigger rules** da seção 8.
- O extra do Asset produzido é gravado como na task `carregar` do `pedidos_mensal`: `outlet_events[...].extra = {...}`.

</details>

Solução possível: [`desafios/gabarito/desafio_5.py`](desafios/gabarito/desafio_5.py).

---

# Parte 6 — Avançado: três fontes, três formas de captura

> **Parte opcional.** Leva cerca de 90 minutos e usa uma **segunda instância EC2**, com os sistemas de origem da empresa. As Partes 1 a 5 não dependem dela. Ela usa duas Connections e o Pool da seção 4; se você está numa instância nova, o passo 13.a.1 os recria.

Até aqui, os dados chegavam prontos: um arquivo por mês, numa pasta. Na prática, cada sistema da empresa entrega os seus dados de um jeito e num horário. Nesta parte, um relatório depende de três fontes, cada uma capturada de uma forma diferente:

| Fonte | Sistema de origem | Captura | Quando o dia fica pronto |
|---|---|---|---|
| Clientes | CRM (`crm.clientes`) | **Full**: a tabela inteira, todo dia | 01:00 |
| Pagamentos | Serviço de pagamentos (`pagamentos.pagamentos`) | **Delta**: só as linhas que mudaram, pela coluna `atualizado_em` | 03:00 |
| Pedidos | Loja (`loja.pedidos`) | **CDC** (*change data capture*): cada INSERT e UPDATE vira um evento no Kafka | quando o fluxo de eventos passa da meia-noite |

O relatório é o do desafio do laboratório [pyspark-poo](https://github.com/labzinho/pyspark-poo), agora diário: os pedidos do **dia anterior (D-1)** cujo pagamento foi **recusado** (`status=false`) embora a avaliação antifraude o considere **legítimo** (`fraude=false`). São vendas que o time comercial pode recuperar: o relatório traz a UF, a forma de pagamento, o valor total, a data do pedido e o nome e o e-mail do cliente.

![Arquitetura da Parte 6: a instância de fontes (MySQL com os bancos crm, pagamentos e loja, Kafka, Kafka Connect com Debezium e o gerador de dados) e a instância da plataforma (Airflow, Spark e datalake); clientes chegam por carga full, pagamentos por delta e pedidos por CDC via Kafka; o relatório D-1 sai quando as três fontes entregam o mesmo dia](diagramas/08-arquitetura-fontes.svg)

As fontes ficam numa instância separada, como em produção: o orquestrador não roda na máquina do banco transacional, e o Airflow e o Spark chegam a elas pela rede.

## 12. A instância de fontes

### 12.a. Subindo a segunda instância

No **CloudShell** (o mesmo do [Passo 1](#passo-1-abrir-o-aws-cloudshell)), com a instância do Airflow já criada:

```sh
curl -sS https://raw.githubusercontent.com/labzinho/airflow-orchestration-demo/main/launch-lab-fontes.sh | bash

```

O script cria a instância `lab-airflow-fontes-<data e hora>` na **mesma subnet e no mesmo Security Group** da instância do Airflow, libera o tráfego entre as duas (uma regra do Security Group que aceita conexões vindas dele mesmo) e, no fim, mostra o **IP privado** das fontes:

```
 IP privado (fontes): 172.31.20.15
 No terminal da IDE:  configurar-fontes 172.31.20.15
```

O IP privado não muda quando a instância é parada e religada. Aguarde de 2 a 3 minutos para o Docker baixar a imagem. Fora da AWS, veja o [Apêndice D](#d-execução-local).

A instância roda um container com quatro serviços:

| Serviço | Porta | Papel |
|---|---|---|
| MySQL 8.4 | `3306` | Bancos `crm`, `pagamentos` e `loja`, com o *binlog* (o log de alterações) ligado para o CDC |
| Kafka 4.3 | `9092` | Recebe os eventos de CDC dos pedidos |
| Kafka Connect + Debezium | `8083` | Lê o binlog do MySQL e publica cada alteração no Kafka |
| Gerador de dados | `8090` | Simula a empresa funcionando: clientes, pedidos e pagamentos chegando o tempo todo |

### 12.b. Apontando a plataforma para as fontes

De volta ao **terminal da IDE**, aponte o nome `fontes` para o IP privado mostrado pelo script:

```sh
# 12.b.1
configurar-fontes <IP-PRIVADO-DAS-FONTES>

```

Output esperado:
```
[configurar-fontes] fontes -> 172.24.0.2
  ✓ MySQL          fontes:3306
  ✓ Kafka          fontes:9092
  ✓ Kafka Connect  fontes:8083
  ✓ gerador        fontes:8090
```

O comando grava o endereço no `/etc/hosts` do container (e no workspace, para sobreviver a reinícios) e testa as quatro portas. Daqui em diante, tudo usa o nome `fontes`.

### 12.c. O que há nas fontes

O gerador começou a trabalhar quando a instância subiu: criou o histórico dos **7 dias anteriores** e segue gerando, ao vivo, cerca de 2 mil pedidos por dia (um a cada 45 segundos, em média), com os pagamentos de cada um e alguns cadastros novos. Um resumo por dia, no horário de São Paulo:

```sh
# 12.c.1
gerador status

```

Output esperado:
```
Dia zero: 2026-11-29   Marca d'agua: 2026-11-29T21:52:25-03:00   Clientes: 15168
DIA         PEDIDOS PAGAMENTOS RECUSADOS_LEGITIMOS VALOR_RECUSADO CLIENTES_NOVOS
2026-11-22     2059       1967                  97      124555.00             27
2026-11-23     1900       1903                 102      115543.50             24
2026-11-24     1953       1913                 105      139630.00             19
2026-11-25     1984       1966                  90      136639.50             26
2026-11-26     1900       1893                  96      156477.50             15
2026-11-27     1951       1919                 101      115593.00             22
2026-11-28     1944       1926                  91      102220.50             18
2026-11-29     1780       1751                  79      123125.50             17
```

O **dia zero** é o dia em que a instância de fontes subiu. Os dias anteriores a ele têm **sempre os mesmos números**, para qualquer aluno e qualquer data: o gerador usa uma semente fixa para cada dia. As datas mudam; as contagens e os valores, não. A última linha, a de hoje, cresce ao vivo.

> **Faça a Parte 6 no mesmo dia em que subir a instância de fontes.** As saídas esperadas são as do dia anterior ao dia zero (o "D-1" da linha de 2026-11-28 acima). Se você voltar num outro dia, o D-1 será outro, e os números também.

Uma olhada no banco de pagamentos, com o cliente `mysql`:

```sh
# 12.c.2
DIA=$(TZ=America/Sao_Paulo date -d yesterday +%F)
echo "D-1: $DIA"
mysql -h fontes -u airflow -pairflow -t -e "
SELECT forma_pagamento, status, fraude, COUNT(*) AS pagamentos
FROM pagamentos.pagamentos
WHERE processado_em >= '$DIA 03:00' AND processado_em < DATE_ADD('$DIA 03:00', INTERVAL 1 DAY)
GROUP BY forma_pagamento, status, fraude ORDER BY forma_pagamento, status, fraude;" 2>/dev/null

```

Output esperado:
```
D-1: 2026-11-28
+-----------------+--------+--------+------------+
| forma_pagamento | status | fraude | pagamentos |
+-----------------+--------+--------+------------+
| BOLETO          |      0 |      0 |          3 |
| BOLETO          |      0 |      1 |          9 |
| BOLETO          |      1 |      0 |         67 |
| CARTAO_CREDITO  |      0 |      0 |         62 |
| CARTAO_CREDITO  |      0 |      1 |        120 |
| CARTAO_CREDITO  |      1 |      0 |       1093 |
| PIX             |      0 |      0 |         26 |
| PIX             |      0 |      1 |         38 |
| PIX             |      1 |      0 |        508 |
+-----------------+--------+--------+------------+
```

A variável `DIA` guarda o D-1 (ontem, no horário de São Paulo); as seções seguintes a usam. No banco, as datas ficam em **UTC**: o dia de São Paulo vai das 03:00 de um dia às 03:00 do seguinte. As linhas com `status = 0` e `fraude = 0` são os recusados legítimos: os do relatório.

## 13. Três formas de captura

### 13.a. Connections e a tabela do relatório

As fontes entram no Airflow como **Connections**, como na seção 4.b. Os jobs Spark recebem host, porta, usuário e senha por elas.

Os DAGs desta parte também usam o que foi criado na seção 4: a Connection `spark_default` (o cluster Spark), a `postgres_ecommerce` (onde o relatório é publicado) e o Pool `spark`. As três primeiras linhas os recriam caso você esteja numa instância nova; se eles já existem, nada muda. Sem o Pool, as tasks ficariam em `scheduled` para sempre, sem erro nenhum:

```sh
# 13.a.1
airflow connections add spark_default --conn-type spark --conn-host spark://localhost --conn-port 7077 >/dev/null 2>&1
airflow connections add postgres_ecommerce --conn-uri postgresql://barbosa@localhost:5432/ecommerce >/dev/null 2>&1
airflow pools set spark 1 "Jobs submetidos ao cluster Spark do laboratorio" >/dev/null
airflow connections add mysql_fontes --conn-uri mysql://airflow:airflow@fontes:3306 2>&1 | grep Successfully
airflow connections add kafka_fontes --conn-type generic --conn-host fontes --conn-port 9092 2>&1 | grep Successfully
psql -d ecommerce -c "
CREATE TABLE recusados_d1 (
    dia             date          NOT NULL,
    id_pedido       char(36)      NOT NULL,
    uf              char(2)       NOT NULL,
    forma_pagamento varchar(20)   NOT NULL,
    valor_total     numeric(12,2) NOT NULL,
    data_pedido     timestamp     NOT NULL,
    nome            varchar(100),
    email           varchar(150),
    PRIMARY KEY (dia, id_pedido)
);"

```

Output esperado:
```
Successfully added `conn_id`=mysql_fontes
Successfully added `conn_id`=kafka_fontes
CREATE TABLE
```

### 13.b. Full: o cadastro de clientes

O cadastro tem 15 mil clientes. É pequeno: copiar a tabela inteira todo dia custa segundos e dispensa saber o que mudou. É a carga **full**, e cada dia vira um **snapshot** (uma fotografia) numa partição própria. O job Spark lê a tabela pelo **JDBC** e grava em `raw/clientes/dt=AAAA-MM-DD`:

```sh
# 13.b.1
cat > ~/project/jobs/clientes_full.py <<'EOF'
"""Carga full do cadastro de clientes (crm.clientes). Uso: spark-submit clientes_full.py AAAA-MM-DD"""
import os
import sys

from pyspark.sql import SparkSession, functions as F

dia = sys.argv[1]
DATALAKE = "/home/barbosa/project/datalake"

spark = (SparkSession.builder
         .appName(f"clientes_full_{dia}")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# Tabela inteira, como está AGORA: o snapshot "do dia" é o estado na hora da extração
clientes = (spark.read.format("jdbc")
            .option("url", os.environ["MYSQL_URL"])
            .option("user", os.environ["MYSQL_USER"])
            .option("password", os.environ["MYSQL_PASSWORD"])
            .option("dbtable", "crm.clientes")
            .load()
            .withColumn("extraido_em", F.current_timestamp())
            .withColumn("dt", F.lit(dia)))

(clientes.coalesce(1)
 .write.mode("overwrite")
 .partitionBy("dt")
 .parquet(f"{DATALAKE}/raw/clientes"))

snapshot = spark.read.parquet(f"{DATALAKE}/raw/clientes").where(F.col("dt") == dia)
fim_do_dia = F.to_utc_timestamp(F.date_add(F.lit(dia).cast("date"), 1), "America/Sao_Paulo")
depois = snapshot.where(F.col("criado_em") >= fim_do_dia).count()
alterados = snapshot.where((F.col("atualizado_em") >= fim_do_dia) & (F.col("criado_em") < fim_do_dia)).count()
print(f"[clientes_full] {dia}: {snapshot.count()} clientes no snapshot "
      f"({depois} cadastrados e {alterados} alterados depois do fim do dia)")
spark.stop()
EOF

```

O DAG roda todo dia à 01:00 de São Paulo e processa o dia anterior:

```sh
# 13.b.2
cat > ~/project/dags/ingestao_clientes.py <<'EOF'
"""Carga full diaria do cadastro de clientes (CRM), a 01:00 de Sao Paulo, com o snapshot do dia anterior."""
from datetime import datetime

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.sdk import Asset, CronPartitionTimetable, dag, task

CLIENTES = Asset("fontes.clientes")
MYSQL = {
    "MYSQL_URL": "jdbc:mysql://{{ conn.mysql_fontes.host }}:{{ conn.mysql_fontes.port }}/?connectionTimeZone=UTC",
    "MYSQL_USER": "{{ conn.mysql_fontes.login }}",
    "MYSQL_PASSWORD": "{{ conn.mysql_fontes.password }}",
}


@dag(
    # roda todo dia a 01:00 e processa a particao do dia anterior (partition_key = AAAA-MM-DD)
    schedule=CronPartitionTimetable("0 1 * * *", timezone="America/Sao_Paulo", run_offset=-1, key_format="%Y-%m-%d"),
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["fontes"],
)
def ingestao_clientes():

    extrair = SparkSubmitOperator(
        task_id="extrair",
        conn_id="spark_default",
        application="/home/barbosa/project/jobs/clientes_full.py",
        application_args=["{{ dag_run.partition_key }}"],
        env_vars=MYSQL,
        name="clientes_full",
        pool="spark",
    )

    @task(outlets=[CLIENTES])
    def publicar(dag_run=None, outlet_events=None):
        outlet_events[CLIENTES].add_partitions(dag_run.partition_key)
        print(f"Asset fontes.clientes: particao {dag_run.partition_key}")

    extrair >> publicar()


ingestao_clientes()
EOF

```

Três recursos novos:

| Recurso | Onde | O que faz |
|---|---|---|
| **Agenda por partição** | `CronPartitionTimetable(..., run_offset=-1, key_format="%Y-%m-%d")` | Em vez de um *data interval* (seção 7), cada execução recebe uma **chave de partição**: a execução da 01:00 do dia 29 processa a partição `2026-11-28`. O `run_offset=-1` diz "a partição do dia anterior ao da execução" |
| **`dag_run.partition_key`** | `application_args` e `publicar` | A chave da execução (`AAAA-MM-DD`), disponível nos templates e nas tasks |
| **Partição no Asset** | `outlet_events[CLIENTES].add_partitions(...)` | O evento do Asset diz **qual dia** ficou pronto, não só que o Asset foi atualizado |

As credenciais chegam ao job por `env_vars`, com templates que leem a Connection (`{{ conn.mysql_fontes.password }}`): nada de senha no código.

### 13.c. Delta: os pagamentos

A tabela de pagamentos cresce sem parar; copiá-la inteira todo dia não escala. A carga **delta** traz só as linhas que mudaram, pela coluna `atualizado_em`, que o serviço de pagamentos atualiza a cada gravação:

```sql
WHERE atualizado_em >= <início do dia anterior> AND atualizado_em < <fim do dia>
```

A janela começa **um dia antes** do dia processado. Essa **margem** (*lookback*) pega linhas gravadas com a data de ontem que só ficaram visíveis depois da extração de ontem (uma transação longa, uma réplica atrasada). Como cada pagamento pode então chegar duas vezes, o job faz um **upsert**: junta o delta com o que já existe nas partições afetadas e fica com a versão mais recente de cada `id_pagamento`. As partições são pelo **dia do processamento** do pagamento:

```sh
# 13.c.1
cat > ~/project/jobs/pagamentos_delta.py <<'EOF'
"""Delta diário de pagamentos (por atualizado_em, com 1 dia de margem). Uso: spark-submit pagamentos_delta.py AAAA-MM-DD"""
import os
import sys

from pyspark.sql import SparkSession, Window, functions as F

dia = sys.argv[1]
DATALAKE = "/home/barbosa/project/datalake"
DESTINO = f"{DATALAKE}/curated/pagamentos"

spark = (SparkSession.builder
         .appName(f"pagamentos_delta_{dia}")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# Janela em UTC (como no banco): [inicio do dia anterior, fim do dia) no horario de Sao Paulo.
# O dia anterior e a margem: pega o que foi gravado com data de ontem depois da extracao de ontem.
ini, fim = spark.sql(f"""SELECT to_utc_timestamp(date_sub(DATE'{dia}', 1), 'America/Sao_Paulo'),
                                to_utc_timestamp(date_add(DATE'{dia}', 1), 'America/Sao_Paulo')""").first()
consulta = (f"(SELECT * FROM pagamentos.pagamentos "
            f"WHERE atualizado_em >= '{ini}' AND atualizado_em < '{fim}') AS delta")

delta = (spark.read.format("jdbc")
         .option("url", os.environ["MYSQL_URL"])
         .option("user", os.environ["MYSQL_USER"])
         .option("password", os.environ["MYSQL_PASSWORD"])
         .option("dbtable", consulta)
         .load()
         .withColumn("dia_processamento",
                     F.date_format(F.from_utc_timestamp("processado_em", "America/Sao_Paulo"), "yyyy-MM-dd")))

dias = sorted(r[0] for r in delta.select("dia_processamento").distinct().collect())
linhas = delta.count()

# Upsert por id_pagamento nas particoes tocadas: le o que ja existe, junta com o delta e fica
# com a versao mais recente de cada pagamento (o delta reextrai a margem: nada pode duplicar)
try:
    existentes = spark.read.parquet(DESTINO).where(F.col("dia_processamento").isin(dias))
    todos = existentes.unionByName(delta)
except Exception:                     # primeira carga: o destino ainda nao existe
    todos = delta
mais_recente = Window.partitionBy("id_pagamento").orderBy(F.desc("atualizado_em"))
pagamentos = (todos.withColumn("_n", F.row_number().over(mais_recente))
              .where("_n = 1").drop("_n")
              .localCheckpoint())     # materializa antes de sobrescrever as particoes lidas

(pagamentos.repartition("dia_processamento")
 .write.mode("overwrite")
 .partitionBy("dia_processamento")
 .parquet(DESTINO))

do_dia = spark.read.parquet(DESTINO).where(F.col("dia_processamento") == dia)
recusados = do_dia.where(~F.col("status") & ~F.col("fraude"))
print(f"[pagamentos_delta] {dia}: {linhas} linhas na janela [{ini}, {fim}) UTC, particoes {', '.join(dias)}")
print(f"[pagamentos_delta] {dia}: {do_dia.count()} pagamentos processados no dia, "
      f"{recusados.count()} recusados legitimos")
spark.stop()
EOF

```

O DAG é como o dos clientes, às 03:00:

```sh
# 13.c.2
cat > ~/project/dags/ingestao_pagamentos.py <<'EOF'
"""Delta diario de pagamentos, as 03:00 de Sao Paulo: o que mudou no dia anterior (com 1 dia de margem)."""
from datetime import datetime

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.sdk import Asset, CronPartitionTimetable, dag, task

PAGAMENTOS = Asset("fontes.pagamentos")
MYSQL = {
    "MYSQL_URL": "jdbc:mysql://{{ conn.mysql_fontes.host }}:{{ conn.mysql_fontes.port }}/?connectionTimeZone=UTC",
    "MYSQL_USER": "{{ conn.mysql_fontes.login }}",
    "MYSQL_PASSWORD": "{{ conn.mysql_fontes.password }}",
}


@dag(
    schedule=CronPartitionTimetable("0 3 * * *", timezone="America/Sao_Paulo", run_offset=-1, key_format="%Y-%m-%d"),
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["fontes"],
)
def ingestao_pagamentos():

    extrair = SparkSubmitOperator(
        task_id="extrair",
        conn_id="spark_default",
        application="/home/barbosa/project/jobs/pagamentos_delta.py",
        application_args=["{{ dag_run.partition_key }}"],
        env_vars=MYSQL,
        name="pagamentos_delta",
        pool="spark",
    )

    @task(outlets=[PAGAMENTOS])
    def publicar(dag_run=None, outlet_events=None):
        outlet_events[PAGAMENTOS].add_partitions(dag_run.partition_key)
        print(f"Asset fontes.pagamentos: particao {dag_run.partition_key}")

    extrair >> publicar()


ingestao_pagamentos()
EOF

```

### 13.d. CDC: os pedidos

Um pedido muda de estado: nasce `CRIADO` e vira `APROVADO` ou `RECUSADO` quando o pagamento é processado. Para não perder nenhuma mudança (nem as deleções, que um delta por `atualizado_em` não vê), a loja usa **CDC**: o **Debezium** lê o *binlog* do MySQL, o log em que o banco registra cada alteração, e publica cada INSERT e UPDATE como um evento no Kafka. O Kafka Connect, que roda o Debezium, recebe a configuração do conector pela API REST.

![CDC dos pedidos: o MySQL registra cada alteração no binlog; o Debezium, no Kafka Connect, publica eventos r, c e u no tópico cdc.loja.pedidos; o DAG cdc_pedidos lê o tópico a cada 10 minutos com Spark availableNow e grava a bronze; o DAG pedidos_estado espera a marca d'água passar da meia-noite e consolida o estado de cada pedido no fechamento do dia](diagramas/09-cdc-pedidos.svg)

Registre o conector:

```sh
# 13.d.1
cat > ~/project/pedidos-cdc.json <<'EOF'
{
  "name": "pedidos-cdc",
  "config": {
    "connector.class": "io.debezium.connector.mysql.MySqlConnector",
    "tasks.max": "1",
    "database.hostname": "localhost",
    "database.port": "3306",
    "database.user": "debezium",
    "database.password": "debezium",
    "database.server.id": "5400",
    "topic.prefix": "cdc",
    "database.include.list": "loja",
    "table.include.list": "loja.pedidos",
    "schema.history.internal.kafka.bootstrap.servers": "localhost:9092",
    "schema.history.internal.kafka.topic": "cdc.schema-history",
    "snapshot.mode": "initial",
    "decimal.handling.mode": "string",
    "time.precision.mode": "connect",
    "heartbeat.interval.ms": "10000"
  }
}
EOF
curl -sS -X POST -H "Content-Type: application/json" http://fontes:8083/connectors -d @$HOME/project/pedidos-cdc.json | jq -r '.name'
sleep 30
curl -sS http://fontes:8083/connectors/pedidos-cdc/status | jq -c '{conector: .connector.state, tasks: [.tasks[].state]}'

```

Output esperado:
```
pedidos-cdc
{"conector":"RUNNING","tasks":["RUNNING"]}
```

O `database.hostname` é `localhost` porque quem conecta no MySQL é o Kafka Connect, que roda na própria instância de fontes. Com `snapshot.mode=initial`, o conector primeiro publica o **estado atual** de todos os pedidos (eventos `op=r`, de *read*) e depois passa a publicar cada alteração (`op=c` para INSERT, `op=u` para UPDATE). O primeiro evento do tópico, lido com o `kcat`:

```sh
# 13.d.2
kcat -b fontes:9092 -t cdc.loja.pedidos -C -o beginning -c 1 -e -q | jq -c '{op, ts_ms, after: (.after | {id_pedido, status, criado_em, atualizado_em})}'
kcat -b fontes:9092 -t cdc.loja.pedidos -C -o -1 -c 1 -e -q | jq -c '{op, ts_ms, before: .before.status, after: .after.status}'

```

Output esperado:
```
{"op":"r","ts_ms":1795999953695,"after":{"id_pedido":"000388ed-1068-4853-8c10-5c93b7b5602e","status":"APROVADO","criado_em":1795557549362,"atualizado_em":1795557654453}}
{"op":"c","ts_ms":1795999979990,"before":null,"after":"CRIADO"}
```

Repare em dois relógios. O `criado_em` e o `atualizado_em` (em milissegundos desde 1970) são a **hora do evento**: quando o pedido mudou. O `ts_ms` é a **hora da captura**: quando o Debezium leu a alteração. No snapshot, a captura é de agora, mas o pedido é de dias atrás. A segunda linha é um evento ao vivo (o seu será outro, mas com `op` igual a `c` ou `u`).

**Quem lê o tópico não é o Airflow.** O Airflow não processa fluxos de eventos: ele agenda trabalho. O job Spark abaixo usa o **Structured Streaming** com `trigger(availableNow=True)`: lê tudo o que chegou ao tópico desde a última leitura (o *checkpoint* guarda o *offset*, a posição no tópico), grava na camada **bronze** e termina. O Airflow o executa a cada 10 minutos: é um **micro-lote**. No fim, o job grava a **marca d'água**: o maior `atualizado_em` já gravado na bronze.

```sh
# 13.d.3
cat > ~/project/jobs/pedidos_cdc.py <<'EOF'
"""Le os eventos novos do topico de CDC dos pedidos e grava na camada bronze. Uso: spark-submit pedidos_cdc.py"""
import json
import os

from pyspark.sql import SparkSession, functions as F, types as T

DATALAKE = "/home/barbosa/project/datalake"
BRONZE = f"{DATALAKE}/bronze/pedidos_cdc"

spark = (SparkSession.builder
         .appName("pedidos_cdc")
         .config("spark.sql.session.timeZone", "UTC")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

# Schema explicito do envelope do Debezium (sem inferencia)
pedido = T.StructType([
    T.StructField("id_pedido", T.StringType()),
    T.StructField("id_cliente", T.IntegerType()),
    T.StructField("produto", T.StringType()),
    T.StructField("valor_unitario", T.StringType()),     # DECIMAL chega como texto (decimal.handling.mode=string)
    T.StructField("quantidade", T.IntegerType()),
    T.StructField("uf", T.StringType()),
    T.StructField("status", T.StringType()),
    T.StructField("criado_em", T.LongType()),            # DATETIME chega em milissegundos
    T.StructField("atualizado_em", T.LongType()),
])
envelope = T.StructType([
    T.StructField("op", T.StringType()),                 # r = snapshot, c = insert, u = update, d = delete
    T.StructField("ts_ms", T.LongType()),                # hora da captura pelo Debezium
    T.StructField("before", pedido),
    T.StructField("after", pedido),
    T.StructField("source", T.StructType([T.StructField("snapshot", T.StringType())])),
])


def ms(coluna):
    return F.timestamp_millis(coluna)


eventos = (spark.readStream.format("kafka")
           .option("kafka.bootstrap.servers", os.environ["KAFKA_BOOTSTRAP"])
           .option("subscribe", "cdc.loja.pedidos")
           .option("startingOffsets", "earliest")
           .load()
           .where(F.col("value").isNotNull())            # tombstones depois de um delete
           .select(F.from_json(F.col("value").cast("string"), envelope).alias("e"), "partition", "offset")
           .select(F.col("e.op").alias("op"),
                   ms("e.ts_ms").alias("capturado_em"),
                   F.col("e.before.status").alias("status_antes"),
                   "e.after.id_pedido", "e.after.id_cliente", "e.after.produto",
                   F.col("e.after.valor_unitario").cast("decimal(10,2)").alias("valor_unitario"),
                   "e.after.quantidade", "e.after.uf", "e.after.status",
                   ms("e.after.criado_em").alias("criado_em"),
                   ms("e.after.atualizado_em").alias("atualizado_em"),
                   "partition", "offset")
           .withColumn("dt_captura",
                       F.date_format(F.from_utc_timestamp("capturado_em", "America/Sao_Paulo"), "yyyy-MM-dd")))

# availableNow: processa tudo o que ha no topico desde o ultimo checkpoint e termina
consulta = (eventos.writeStream
            .format("parquet")
            .option("path", BRONZE)
            .option("checkpointLocation", f"{DATALAKE}/_checkpoints/pedidos_cdc")
            .partitionBy("dt_captura")
            .trigger(availableNow=True)
            .start())
consulta.awaitTermination()
novos = sum(p["numInputRows"] for p in consulta.recentProgress)

# Marca d'agua: o maior atualizado_em (hora do evento) ja gravado na bronze
bronze = spark.read.parquet(BRONZE)
marca, captura = bronze.agg(F.max("atualizado_em"), F.max("capturado_em")).first()
with open(f"{BRONZE}/_marca_dagua.json", "w") as f:
    json.dump({"atualizado_em": marca.isoformat(), "capturado_em": captura.isoformat()}, f)
print(f"[pedidos_cdc] {novos} eventos novos; bronze com {bronze.count()} eventos; "
      f"marca d'agua (hora do evento) {marca.isoformat()} UTC")
spark.stop()
EOF

```

A bronze guarda **eventos**, não pedidos: o mesmo pedido aparece várias vezes. O relatório precisa do **estado de cada pedido no fechamento do dia**: para cada pedido, o último evento com hora do evento até a meia-noite:

```sh
# 13.d.4
cat > ~/project/jobs/pedidos_estado.py <<'EOF'
"""Estado de cada pedido no fechamento do dia, a partir dos eventos de CDC. Uso: spark-submit pedidos_estado.py AAAA-MM-DD"""
import sys

from pyspark.sql import SparkSession, Window, functions as F

dia = sys.argv[1]
DATALAKE = "/home/barbosa/project/datalake"

spark = (SparkSession.builder
         .appName(f"pedidos_estado_{dia}")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

fim_do_dia = F.to_utc_timestamp(F.date_add(F.lit(dia).cast("date"), 1), "America/Sao_Paulo")

# Ultimo evento de cada pedido com hora do evento ate o fim do dia (o que veio depois e de outro dia)
ultimo = Window.partitionBy("id_pedido").orderBy(F.desc("atualizado_em"), F.desc("offset"))
estado = (spark.read.parquet(f"{DATALAKE}/bronze/pedidos_cdc")
          .where((F.col("op") != "d") & (F.col("atualizado_em") < fim_do_dia))
          .withColumn("_n", F.row_number().over(ultimo))
          .where("_n = 1")
          .select("id_pedido", "id_cliente", "produto", "valor_unitario", "quantidade", "uf", "status",
                  "criado_em", "atualizado_em")
          .withColumn("dt", F.lit(dia)))

(estado.coalesce(1)
 .write.mode("overwrite")
 .partitionBy("dt")
 .parquet(f"{DATALAKE}/curated/pedidos_estado"))

salvo = spark.read.parquet(f"{DATALAKE}/curated/pedidos_estado").where(F.col("dt") == dia)
por_status = ", ".join(f"{r['status']} {r['count']}" for r in salvo.groupBy("status").count().orderBy("status").collect())
print(f"[pedidos_estado] {dia}: {salvo.count()} pedidos no fechamento do dia ({por_status})")
spark.stop()
EOF

```

**Quando o dia está fechado?** Num arquivo, "chegou" é sim ou não. Num fluxo de eventos, sempre pode chegar mais um. A regra usada aqui: o dia D-1 está fechado quando a marca d'água passa da meia-noite **mais uma tolerância** de 15 minutos para eventos atrasados. Um sensor espera essa condição. Os dois DAGs ficam no mesmo arquivo:

```sh
# 13.d.5
cat > ~/project/dags/cdc_pedidos.py <<'EOF'
"""Pedidos por CDC: micro-lotes do Kafka para a bronze e, uma vez por dia, o estado no fechamento do dia."""
import json
from datetime import datetime, timedelta

import pendulum

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.sdk import Asset, CronPartitionTimetable, CronTriggerTimetable, PokeReturnValue, dag, task

PEDIDOS = Asset("fontes.pedidos")
MARCA_DAGUA = "/home/barbosa/project/datalake/bronze/pedidos_cdc/_marca_dagua.json"
TOLERANCIA = timedelta(minutes=15)    # espera por eventos atrasados depois da meia-noite


@dag(
    schedule=CronTriggerTimetable("*/10 * * * *", timezone="UTC"),   # um micro-lote a cada 10 minutos
    start_date=datetime(2026, 1, 1),
    catchup=False,
    max_active_runs=1,
    tags=["fontes"],
)
def cdc_pedidos():
    SparkSubmitOperator(
        task_id="ler_topico",
        conn_id="spark_default",
        application="/home/barbosa/project/jobs/pedidos_cdc.py",
        env_vars={"KAFKA_BOOTSTRAP": "{{ conn.kafka_fontes.host }}:{{ conn.kafka_fontes.port }}"},
        name="pedidos_cdc",
        pool="spark",
    )


@dag(
    schedule=CronPartitionTimetable("0 0 * * *", timezone="America/Sao_Paulo", run_offset=-1, key_format="%Y-%m-%d"),
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["fontes"],
)
def pedidos_estado():

    @task.sensor(poke_interval=30, timeout=3600, mode="reschedule")
    def esperar_marca_dagua(dag_run=None):
        # O dia so fecha quando a bronze ja tem eventos de depois da meia-noite (+ tolerancia)
        fim = pendulum.parse(dag_run.partition_key, tz="America/Sao_Paulo").add(days=1)
        try:
            with open(MARCA_DAGUA) as f:
                marca = pendulum.parse(json.load(f)["atualizado_em"], tz="UTC")
        except FileNotFoundError:
            print("A bronze ainda nao tem eventos")
            return PokeReturnValue(is_done=False)
        print(f"marca d'agua {marca.in_tz('America/Sao_Paulo')} / precisa de {fim + TOLERANCIA}")
        return PokeReturnValue(is_done=marca >= fim + TOLERANCIA, xcom_value=marca.isoformat())

    consolidar = SparkSubmitOperator(
        task_id="consolidar",
        conn_id="spark_default",
        application="/home/barbosa/project/jobs/pedidos_estado.py",
        application_args=["{{ dag_run.partition_key }}"],
        name="pedidos_estado",
        pool="spark",
    )

    @task(outlets=[PEDIDOS])
    def publicar(dag_run=None, outlet_events=None):
        outlet_events[PEDIDOS].add_partitions(dag_run.partition_key)
        print(f"Asset fontes.pedidos: particao {dag_run.partition_key}")

    esperar_marca_dagua() >> consolidar >> publicar()


cdc_pedidos()
pedidos_estado()
EOF

```

| Trecho | Função |
|---|---|
| `CronTriggerTimetable("*/10 * * * *")` e `max_active_runs=1` | Um micro-lote a cada 10 minutos, nunca dois ao mesmo tempo (os dois disputariam o mesmo checkpoint) |
| `@task.sensor(..., mode="reschedule")` | Um sensor escrito como função: devolve `PokeReturnValue(is_done=...)`. Em `reschedule`, entre uma verificação e outra a task **libera o slot** e fica no estado `up_for_reschedule`; o **scheduler** a reagenda. Diferente do `deferrable` da seção 9, não precisa do Triggerer |
| `TOLERANCIA` | Quanto esperar por eventos atrasados depois da meia-noite. Maior = relatório mais completo e mais tarde |

## 14. O relatório D-1

### 14.a. O DAG `relatorio_recusados`

O job junta as três fontes do dia: os pagamentos recusados legítimos processados no dia, o estado dos pedidos no fechamento e o snapshot dos clientes. Um pedido que, até a meia-noite, foi pago por outra tentativa não é mais venda a recuperar e sai do relatório:

```sh
# 14.a.1
cat > ~/project/jobs/recusados_d1.py <<'EOF'
"""Relatorio de pagamentos recusados legitimos de um dia. Uso: spark-submit recusados_d1.py AAAA-MM-DD"""
import sys

from pyspark.sql import SparkSession, functions as F

dia = sys.argv[1]
DATALAKE = "/home/barbosa/project/datalake"

spark = (SparkSession.builder
         .appName(f"recusados_d1_{dia}")
         .config("spark.sql.session.timeZone", "UTC")
         .config("spark.sql.sources.partitionOverwriteMode", "dynamic")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")

pagamentos = (spark.read.parquet(f"{DATALAKE}/curated/pagamentos")
              .where((F.col("dia_processamento") == dia) & ~F.col("status") & ~F.col("fraude")))
pedidos = spark.read.parquet(f"{DATALAKE}/curated/pedidos_estado").where(F.col("dt") == dia)
clientes = spark.read.parquet(f"{DATALAKE}/raw/clientes").where(F.col("dt") == dia)

relatorio = (pagamentos.alias("g")
             .join(pedidos.alias("p"), "id_pedido")
             .join(clientes.alias("c"), F.col("p.id_cliente") == F.col("c.id"), "left")
             # pedido pago por outra tentativa ate o fim do dia nao e mais venda a recuperar
             .where(F.col("p.status") != "APROVADO")
             .select(F.lit(dia).cast("date").alias("dia"),
                     "id_pedido",
                     F.col("p.uf").alias("uf"),
                     F.col("g.forma_pagamento").alias("forma_pagamento"),
                     (F.col("p.valor_unitario") * F.col("p.quantidade")).cast("decimal(12,2)").alias("valor_total"),
                     F.from_utc_timestamp("p.criado_em", "America/Sao_Paulo").alias("data_pedido"),
                     F.col("c.nome").alias("nome"),
                     F.col("c.email").alias("email")))

(relatorio.withColumn("dt", F.lit(dia)).coalesce(1)
 .write.mode("overwrite")
 .partitionBy("dt")
 .parquet(f"{DATALAKE}/curated/recusados_d1"))

salvo = spark.read.parquet(f"{DATALAKE}/curated/recusados_d1").where(F.col("dt") == dia)
salvo.groupBy("forma_pagamento").agg(F.count("*").alias("pedidos"), F.sum("valor_total").alias("valor")) \
     .orderBy(F.desc("valor")).show()
total = salvo.agg(F.count("*"), F.sum("valor_total")).first()
print(f"[recusados_d1] {dia}: {total[0]} pedidos a recuperar, R$ {total[1]}")
spark.stop()
EOF

```

O DAG não tem horário. Ele roda quando as **três** fontes publicarem a **mesma partição**:

```sh
# 14.a.2
cat > ~/project/dags/relatorio_recusados.py <<'EOF'
"""Relatorio D-1 de pagamentos recusados legitimos: roda quando as tres fontes entregaram o mesmo dia."""
import csv
import os

import pyarrow.parquet as pq

from airflow.providers.apache.spark.operators.spark_submit import SparkSubmitOperator
from airflow.providers.postgres.hooks.postgres import PostgresHook
from airflow.sdk import Asset, PartitionedAssetTimetable, dag, task
from datetime import datetime

CLIENTES = Asset("fontes.clientes")
PAGAMENTOS = Asset("fontes.pagamentos")
PEDIDOS = Asset("fontes.pedidos")
DATALAKE = "/home/barbosa/project/datalake"
RELATORIOS = "/home/barbosa/project/relatorios"


@dag(
    # dispara quando as TRES fontes publicaram a MESMA particao (o mesmo dia)
    schedule=PartitionedAssetTimetable(assets=CLIENTES & PAGAMENTOS & PEDIDOS),
    start_date=datetime(2026, 1, 1),
    catchup=False,
    tags=["fontes"],
)
def relatorio_recusados():

    gerar = SparkSubmitOperator(
        task_id="gerar",
        conn_id="spark_default",
        application="/home/barbosa/project/jobs/recusados_d1.py",
        application_args=["{{ dag_run.partition_key }}"],
        name="recusados_d1",
        pool="spark",
    )

    @task
    def publicar(dag_run=None):
        dia = dag_run.partition_key
        linhas = pq.read_table(f"{DATALAKE}/curated/recusados_d1/dt={dia}").to_pylist()
        hook = PostgresHook(postgres_conn_id="postgres_ecommerce")
        with hook.get_conn() as conn, conn.cursor() as cur:     # DELETE + INSERT: idempotente e atomico
            cur.execute("DELETE FROM recusados_d1 WHERE dia = %s", (dia,))
            cur.executemany(
                "INSERT INTO recusados_d1 (dia, id_pedido, uf, forma_pagamento, valor_total, data_pedido, nome, email) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s)",
                [(dia, l["id_pedido"], l["uf"], l["forma_pagamento"], l["valor_total"], l["data_pedido"],
                  l["nome"], l["email"]) for l in linhas])
        os.makedirs(RELATORIOS, exist_ok=True)
        with open(f"{RELATORIOS}/recusados-{dia}.csv", "w", newline="") as f:
            w = csv.writer(f)
            w.writerow(["id_pedido", "uf", "forma_pagamento", "valor_total", "data_pedido", "nome", "email"])
            for l in sorted(linhas, key=lambda l: l["data_pedido"]):
                w.writerow([l["id_pedido"], l["uf"], l["forma_pagamento"], l["valor_total"],
                            l["data_pedido"].isoformat(timespec="seconds"), l["nome"], l["email"]])
        total = sum(l["valor_total"] for l in linhas)
        print(f"{dia}: {len(linhas)} pedidos a recuperar, R$ {total}; relatorio em {RELATORIOS}/recusados-{dia}.csv")

    gerar >> publicar()


relatorio_recusados()
EOF

```

Com `schedule=[A, B, C]` ou `A & B & C` (seção 10), o DAG rodaria quando cada Asset tivesse sido atualizado ao menos uma vez desde a última execução, **qualquer que fosse o dia**: os pagamentos de hoje e os pedidos de ontem satisfariam a condição. O `PartitionedAssetTimetable` casa as partições: só dispara quando as três fontes entregaram o **mesmo** dia, e a execução recebe esse dia em `dag_run.partition_key`.

![Linha do tempo do D-1: os clientes ficam prontos à 01:00, os pagamentos às 03:00 e os pedidos quando a marca d'água do CDC passa da meia-noite mais a tolerância; o relatório só dispara quando a terceira fonte publica a partição do mesmo dia; um evento de pagamentos de outro dia não dispara nada](diagramas/10-particoes-d1.svg)

### 14.b. As fontes chegam em momentos diferentes

Em produção, cada fonte fica pronta na sua hora. Aqui, você controla a ordem despausando um DAG de cada vez. Comece pelo relatório e pelo estado dos pedidos, **antes** de ler o tópico pela primeira vez:

```sh
# 14.b.1
for d in ingestao_clientes ingestao_pagamentos cdc_pedidos pedidos_estado relatorio_recusados; do aguardar-dag $d >/dev/null; done
airflow dags unpause relatorio_recusados >/dev/null
airflow dags unpause pedidos_estado >/dev/null
sleep 45
airflow dags list-runs pedidos_estado -o json | jq -r '.[] | .run_id'
RUN_ID=$(airflow dags list-runs pedidos_estado -o json | jq -r '.[0].run_id')
airflow tasks states-for-dag-run pedidos_estado "$RUN_ID" -o json | jq -r '.[] | "\(.task_id): \(if (.state // "") == "" then "sem estado" else .state end)"' | sort

```

Output esperado:
```
scheduled__2026-11-29T03:00:00+00:00__2026-11-28__AVuVybZX
consolidar: sem estado
esperar_marca_dagua: up_for_reschedule
publicar: sem estado
```

Ao despausar, o Airflow criou a execução mais recente, a da partição de **ontem** (o fim do `run_id`). Como `catchup=False`, não criou as dos dias anteriores. O sensor está em `up_for_reschedule`: a bronze ainda não existe, e nenhum dia está fechado.

Agora, a 01:00 chega para o CRM:

```sh
# 14.b.2
airflow dags unpause ingestao_clientes >/dev/null
sleep 10
aguardar-dag ingestao_clientes >/dev/null
RUN_ID=$(airflow dags list-runs ingestao_clientes -o json | jq -r '.[0].run_id')
grep -h 'clientes_full\]' $AIRFLOW_HOME/logs/dag_id=ingestao_clientes/run_id=$RUN_ID/task_id=extrair/attempt=1.log | jq -r '.event'
airflow dags list-runs relatorio_recusados -o json | jq -r 'length'

```

Output esperado:
```
[clientes_full] 2026-11-28: 15168 clientes no snapshot (17 cadastrados e 21 alterados depois do fim do dia)
0
```

O snapshot "de ontem" já tem clientes cadastrados e alterados **hoje**: a carga full traz o estado da tabela na hora da extração, não no fim do dia. Os seus números variam com a hora. O relatório ainda não rodou (`0` execuções). Em **Assets**, na UI, clique em `fontes.clientes`: a página mostra o evento com a partição de ontem.

Às 03:00, os pagamentos:

```sh
# 14.b.3
airflow dags unpause ingestao_pagamentos >/dev/null
sleep 10
aguardar-dag ingestao_pagamentos >/dev/null
RUN_ID=$(airflow dags list-runs ingestao_pagamentos -o json | jq -r '.[0].run_id')
grep -h 'pagamentos_delta\]' $AIRFLOW_HOME/logs/dag_id=ingestao_pagamentos/run_id=$RUN_ID/task_id=extrair/attempt=1.log | jq -r '.event'
airflow dags list-runs relatorio_recusados -o json | jq -r 'length'

```

Output esperado:
```
[pagamentos_delta] 2026-11-28: 3845 linhas na janela [2026-11-27 03:00:00, 2026-11-29 03:00:00) UTC, particoes 2026-11-27, 2026-11-28
[pagamentos_delta] 2026-11-28: 1926 pagamentos processados no dia, 91 recusados legitimos
0
```

A janela de 48 horas tocou duas partições (anteontem e ontem). No dia processado, os mesmos 1926 pagamentos e 91 recusados legítimos do `gerador status`. Duas fontes prontas; o relatório continua esperando os pedidos.

Por fim, o CDC:

```sh
# 14.b.4
airflow dags unpause cdc_pedidos >/dev/null
sleep 15
aguardar-dag cdc_pedidos >/dev/null
RUN_ID=$(airflow dags list-runs cdc_pedidos -o json | jq -r 'sort_by(.run_after) | .[0].run_id')
grep -h 'pedidos_cdc\]' $AIRFLOW_HOME/logs/dag_id=cdc_pedidos/run_id=$RUN_ID/task_id=ler_topico/attempt=1.log | jq -r '.event'
sleep 45
aguardar-dag pedidos_estado >/dev/null
RUN_ID=$(airflow dags list-runs pedidos_estado -o json | jq -r '.[0].run_id')
grep -h 'pedidos_estado\]' $AIRFLOW_HOME/logs/dag_id=pedidos_estado/run_id=$RUN_ID/task_id=consolidar/attempt=1.log | jq -r '.event'
sleep 20
aguardar-dag relatorio_recusados

```

Output esperado:
```
[pedidos_cdc] 15482 eventos novos; bronze com 15482 eventos; marca d'agua (hora do evento) 2026-11-30T00:55:17.595000 UTC
[pedidos_estado] 2026-11-28: 13637 pedidos no fechamento do dia (APROVADO 11631, CRIADO 150, RECUSADO 1856)
[aguardar-dag] DAG relatorio_recusados registrado.
[aguardar-dag] Execucoes de relatorio_recusados:
  asset_triggered__2026-11-30T00:55:49.172145+00:00_9ddxH5dS  success
```

O número de pedidos no fechamento depende da hora em que você registrou o conector (passo 13.d.1). No registro, o Debezium tira um **snapshot**: um evento `r` com o estado **atual** de cada pedido, sem o histórico. Um pedido criado ontem e aprovado hoje, antes do registro, chega só com o estado de hoje. O `pedidos_estado` não tem como saber em que status ele estava à meia-noite, e o pedido fica fora do fechamento de ontem. Quanto mais tarde o registro, mais pedidos ficam de fora: o output acima é de um registro por volta das 22:00, e um registro às 10:00 deixa uns 20 pedidos a mais no fechamento. O relatório não muda: um pedido recusado ontem teve a última alteração ontem, e o snapshot traz o status certo. Daqui em diante, com o conector ligado, cada alteração vira um evento, e os fechamentos dos próximos dias ficam completos.

O primeiro micro-lote leu o tópico inteiro (o snapshot e os eventos ao vivo). O bloco mostra o log dessa primeira execução: se você despausou o DAG perto de um múltiplo de 10 minutos, uma segunda já rodou em seguida e leu só os poucos eventos novos. A marca d'água passou da meia-noite de ontem, o sensor liberou a consolidação, e a publicação da partição de pedidos completou o trio: o `relatorio_recusados` **disparou sozinho**, com o `run_id` `asset_triggered__...`. O resultado:

```sh
# 14.b.5
RUN_ID=$(airflow dags list-runs relatorio_recusados -o json | jq -r '.[0].run_id')
jq -r 'select(.logger == "task.stdout") | .event' $AIRFLOW_HOME/logs/dag_id=relatorio_recusados/run_id=$RUN_ID/task_id=publicar/attempt=1.log
psql -d ecommerce -c "SELECT forma_pagamento, COUNT(*) AS pedidos, SUM(valor_total) AS valor FROM recusados_d1 GROUP BY forma_pagamento ORDER BY valor DESC;"

```

Output esperado:
```
2026-11-28: 91 pedidos a recuperar, R$ 103750.00; relatorio em /home/barbosa/project/relatorios/recusados-2026-11-28.csv
 forma_pagamento | pedidos |  valor
-----------------+---------+----------
 CARTAO_CREDITO  |      62 | 73160.00
 PIX             |      26 | 25590.00
 BOLETO          |       3 |  5000.00
(3 rows)
```

91 pedidos a recuperar, R$ 103.750,00. O relatório para o time comercial fica em `~/project/relatorios/recusados-<dia>.csv`: abra-o na IDE.

Na UI, abra o menu **Assets** e clique em `fontes.pedidos`. O grafo mostra as três fontes ligadas ao `relatorio_recusados` por um nó **E** (as três precisam chegar). À direita, o evento publicado pelo `pedidos_estado`, com a **Chave de partição** e o link para a execução do relatório que ele acionou:

![Página do Asset fontes.pedidos: à esquerda, o grafo com pedidos_estado, ingestao_pagamentos e ingestao_clientes produzindo fontes.pedidos, fontes.pagamentos e fontes.clientes, que se juntam num nó E antes do relatorio_recusados; à direita, um Evento de Asset com fonte pedidos_estado, a execução acionada do relatorio_recusados e a chave de partição 2026-11-28](images/airflow-12-asset-particionado.png)

## 15. Quando os dados não chegam na hora

Até aqui, tudo chegou a tempo. O gerador tem **cenários** que reproduzem os atrasos mais comuns. Cada um age sobre o dia anterior, mostra o que gravou e só é aplicado uma vez:

```sh
# 15.1
gerador cenario --listar

```

Output esperado:
```
pagamento-atrasado   Pagamento de um boleto gravado com a hora de 23:58 do dia (processado_em e atualizado_em), mas que só aparece no banco agora: a extração do dia já passou.
segunda-tentativa    Pedido com pagamento recusado no dia ganha uma segunda tentativa aprovada agora (evento CDC u: RECUSADO -> APROVADO).
pedido-tardio        Pedido criado no dia às 23:59:30, com pagamento recusado às 23:59:40, que só chega agora ao banco (e ao Kafka).
cliente-alterado     Muda agora o e-mail do cliente do último pagamento recusado legítimo do dia (antes das 23:00, para não coincidir com os outros cenários).
```

### 15.a. Um pagamento atrasado

```sh
# 15.a.1
gerador cenario pagamento-atrasado

```

Output esperado:
```
[cenario pagamento-atrasado] dia 2026-11-28
  pedido        772e18b3-a91d-48b7-af2c-a178d94ce9c1  (criado_em 2026-11-28T00:18:20-03:00, UF RJ, R$ 300.00)
  pagamento     BOLETO R$ 285.00 recusado (fraude=false)
  processado_em 2026-11-28T23:58:00-03:00 e atualizado_em 2026-11-28T23:58:00-03:00
  visivel no banco so agora: 2026-11-29T21:56:55-03:00
```

O pagamento tem `atualizado_em` de ontem, 23:58, mas só ficou visível agora: a extração de ontem já não o viu. Em produção, a extração de **hoje** o pegaria sozinha, graças à margem de um dia. Aqui, reprocesse a partição de ontem. Como as execuções particionadas não têm *logical date*, o `clear` é **pela partição**:

```sh
# 15.a.2
DIA=$(TZ=America/Sao_Paulo date -d yesterday +%F)
airflow dags clear ingestao_pagamentos --partition-key $DIA -y >/dev/null 2>&1
sleep 10
aguardar-dag ingestao_pagamentos >/dev/null
RUN_ID=$(airflow dags list-runs ingestao_pagamentos -o json | jq -r '.[0].run_id')
grep -h 'pagamentos_delta\]' $AIRFLOW_HOME/logs/dag_id=ingestao_pagamentos/run_id=$RUN_ID/task_id=extrair/attempt=2.log | jq -r '.event' | tail -1
sleep 15
airflow dags list-runs relatorio_recusados -o json | jq -r 'length'

```

Output esperado:
```
[pagamentos_delta] 2026-11-28: 1927 pagamentos processados no dia, 92 recusados legitimos
1
```

A partição de pagamentos agora tem 92 recusados legítimos, e a `ingestao_pagamentos` publicou de novo a partição. Mas o relatório **não rodou de novo** (continua com 1 execução): o `PartitionedAssetTimetable` espera as **três** fontes publicarem a partição. Um evento de uma fonte só **fica pendente**, à espera das outras duas. Reprocessar o relatório é uma decisão sua:

```sh
# 15.a.3
airflow dags clear relatorio_recusados --partition-key $DIA -y >/dev/null 2>&1
sleep 10
aguardar-dag relatorio_recusados >/dev/null
psql -At -d ecommerce -c "SELECT COUNT(*) || ' pedidos, R\$ ' || SUM(valor_total) FROM recusados_d1 WHERE dia = '$DIA';"

```

Output esperado:
```
92 pedidos, R$ 104050.00
```

O boleto atrasado entrou no relatório.

### 15.b. Uma segunda tentativa

```sh
# 15.b.1
gerador cenario segunda-tentativa

```

Output esperado:
```
[cenario segunda-tentativa] dia 2026-11-28
  pedido        fc3f4765-4081-4e00-b975-a11d5728b5db  (UF MS, R$ 900.00)
  tentativa 1   CARTAO_CREDITO R$ 900.00 recusado em 2026-11-28T01:07:10-03:00
  tentativa 2   PIX R$ 855.00 aprovado em 2026-11-29T21:57:56-03:00 (agora)
  status        RECUSADO -> APROVADO
```

O pedido foi recusado ontem e pago **hoje**, por PIX. Ele continua sendo venda a recuperar no relatório de ontem? Leia o tópico (o `cdc_pedidos` roda a cada 10 minutos; o `trigger` adianta o micro-lote) e reconsolide o dia. Rodar o cenário de novo só mostra o que ele já gravou: o bloco usa isso para pegar o id do pedido.

```sh
# 15.b.2
PEDIDO=$(gerador cenario segunda-tentativa | awk '$1 == "pedido" {print $2}')
airflow dags trigger cdc_pedidos >/dev/null 2>&1
sleep 10
aguardar-dag cdc_pedidos >/dev/null
airflow dags clear pedidos_estado --partition-key $DIA -y >/dev/null 2>&1
sleep 10
aguardar-dag pedidos_estado >/dev/null
python3 - <<EOF
import pyarrow.dataset as ds
import pyarrow.compute as pc
filtro = pc.field("id_pedido") == "$PEDIDO"
bronze = ds.dataset("$HOME/project/datalake/bronze/pedidos_cdc", format="parquet", partitioning="hive")
for e in sorted(bronze.to_table(filter=filtro, columns=["op", "status_antes", "status", "atualizado_em"]).to_pylist(), key=lambda e: e["atualizado_em"]):
    print(f"evento {e['op']}: {e['status_antes']} -> {e['status']} em {e['atualizado_em']} UTC")
estado = ds.dataset("$HOME/project/datalake/curated/pedidos_estado", format="parquet", partitioning="hive")
print("estado no fechamento de $DIA:", estado.to_table(filter=filtro & (pc.field("dt") == "$DIA"), columns=["status"]).to_pylist()[0]["status"])
EOF

```

Output esperado:
```
evento r: None -> RECUSADO em 2026-11-28 04:07:10.973000 UTC
evento u: RECUSADO -> APROVADO em 2026-11-30 00:57:56 UTC
estado no fechamento de 2026-11-28: RECUSADO
```

A bronze tem os dois eventos: o `r` do snapshot (`RECUSADO`) e o `u` de hoje (`RECUSADO -> APROVADO`). O estado **no fechamento de ontem** continua `RECUSADO`: o evento de hoje é de outro dia. O relatório de ontem fica como está (era uma venda a recuperar naquele dia), e o de hoje não terá o pedido, porque ele foi pago. É por isso que o CDC guarda **todas** as mudanças: com o estado de cada dia, um relatório reprocessado amanhã dá o mesmo resultado que deu hoje.

### 15.c. Um pedido que chega tarde

```sh
# 15.c.1
gerador cenario pedido-tardio

```

Output esperado:
```
[cenario pedido-tardio] dia 2026-11-28
  pedido        0a76aeae-3eae-4ee9-a788-afc41f2bd6a7  (cliente 11553, TV, UF SP, R$ 2500.00)
  criado_em     2026-11-28T23:59:30-03:00
  pagamento     CARTAO_CREDITO R$ 2500.00 recusado (fraude=false) em 2026-11-28T23:59:40-03:00
  gravado agora 2026-11-29T21:58:31-03:00: chega ao Kafka com hora de captura de agora
```

Um pedido de ontem, 23:59:30, que só chegou ao banco agora. Para o CDC, ele é um evento novo (`op=c`) com hora do evento de ontem e hora de captura de hoje: chegou **depois da tolerância**, com o dia de ontem já consolidado. Reprocesse as duas partições de ontem que o pedido afeta, a de pedidos e a de pagamentos:

```sh
# 15.c.2
airflow dags trigger cdc_pedidos >/dev/null 2>&1
sleep 10
aguardar-dag cdc_pedidos >/dev/null
airflow dags clear pedidos_estado --partition-key $DIA -y >/dev/null 2>&1
airflow dags clear ingestao_pagamentos --partition-key $DIA -y >/dev/null 2>&1
sleep 10
aguardar-dag pedidos_estado >/dev/null
aguardar-dag ingestao_pagamentos >/dev/null
RUN_ID=$(airflow dags list-runs pedidos_estado -o json | jq -r '.[0].run_id')
grep -h 'pedidos_estado\]' $AIRFLOW_HOME/logs/dag_id=pedidos_estado/run_id=$RUN_ID/task_id=consolidar/attempt=*.log | jq -r '.event' | tail -1
sleep 15
airflow dags list-runs relatorio_recusados -o json | jq -r 'length'

```

Output esperado:
```
[pedidos_estado] 2026-11-28: 13638 pedidos no fechamento do dia (APROVADO 11631, CRIADO 149, RECUSADO 1858)
1
```

Um pedido a mais no fechamento de ontem. As partições de pedidos e de pagamentos foram publicadas de novo, mas falta a de clientes: o relatório continua com 1 execução. Os eventos ficam pendentes.

### 15.d. Um cliente que mudou de e-mail

```sh
# 15.d.1
gerador cenario cliente-alterado

```

Output esperado:
```
[cenario cliente-alterado] dia 2026-11-28
  cliente       13460 (Eloah Brito), do pedido 0cd4e0f9-a6da-4fd6-ba0e-ce1674adaa20
  e-mail        eloah.britomwnfdt@outlook.com -> eloah.britomwnfdt.novo@hotmail.com
  atualizado_em 2026-11-29T21:59:40-03:00 (agora)
```

O cliente trocou de e-mail **hoje**. Reprocesse o snapshot de clientes de ontem:

```sh
# 15.d.2
airflow dags clear ingestao_clientes --partition-key $DIA -y >/dev/null 2>&1
sleep 10
aguardar-dag ingestao_clientes >/dev/null
sleep 20
aguardar-dag relatorio_recusados
psql -At -d ecommerce -c "SELECT COUNT(*) || ' pedidos, R\$ ' || SUM(valor_total) FROM recusados_d1 WHERE dia = '$DIA';"
grep -c '\.novo@' ~/project/relatorios/recusados-$DIA.csv

```

Output esperado:
```
[aguardar-dag] DAG relatorio_recusados registrado.
[aguardar-dag] Execucoes de relatorio_recusados:
  asset_triggered__2026-11-30T00:55:49.172145+00:00_9ddxH5dS  success
  asset_triggered__2026-11-30T00:59:56.504185+00:00_lvr4bTDn  success
93 pedidos, R$ 106550.00
1
```

Duas lições num bloco só:

- **O relatório disparou sozinho.** A partição de clientes completou o trio com os eventos pendentes de pagamentos e de pedidos, publicados nas seções 15.a e 15.c. A nova execução já inclui o pedido tardio: 93 pedidos.
- **O snapshot de ontem tem o e-mail de hoje** (a linha com `.novo@`). Reprocessar uma carga full não reconstrói o passado: a tabela de origem só guarda o estado atual. Se o histórico importa (para auditoria, por exemplo), o snapshot de cada dia precisa ser guardado na hora, ou a fonte precisa de CDC.

### 15.e. Pausando o CDC

E se o Kafka Connect parar? Pause o conector pela API REST e rode um micro-lote:

```sh
# 15.e.1
curl -sS -X PUT http://fontes:8083/connectors/pedidos-cdc/pause
sleep 10
curl -sS http://fontes:8083/connectors/pedidos-cdc/status | jq -c '{conector: .connector.state, tasks: [.tasks[].state]}'
for lote in 1 2; do
    airflow dags trigger cdc_pedidos >/dev/null 2>&1
    sleep 10
    aguardar-dag cdc_pedidos >/dev/null
    RUN_ID=$(airflow dags list-runs cdc_pedidos -o json | jq -r 'sort_by(.run_after) | .[-1].run_id')
    grep -h 'pedidos_cdc\]' $AIRFLOW_HOME/logs/dag_id=cdc_pedidos/run_id=$RUN_ID/task_id=ler_topico/attempt=1.log | jq -r '.event'
    sleep 60
done

```

Output esperado:
```
{"conector":"PAUSED","tasks":["PAUSED"]}
[pedidos_cdc] 2 eventos novos; bronze com 15523 eventos; marca d'agua (hora do evento) 2026-11-30T01:03:23.667000 UTC
[pedidos_cdc] 0 eventos novos; bronze com 15523 eventos; marca d'agua (hora do evento) 2026-11-30T01:03:23.667000 UTC
```

Se o primeiro micro-lote trouxer alguns eventos, são os publicados antes da pausa que ainda não tinham sido lidos; se o agendamento de 10 minutos já os leu, ele vem com `0`. O segundo, um minuto depois, não traz nenhum, embora o gerador continue criando pedidos. A marca d'água parou, e o sensor do `pedidos_estado` de hoje à noite ficaria em `up_for_reschedule` até o CDC voltar. Retome o conector:

```sh
# 15.e.2
curl -sS -X PUT http://fontes:8083/connectors/pedidos-cdc/resume
sleep 10
airflow dags trigger cdc_pedidos >/dev/null 2>&1
sleep 10
aguardar-dag cdc_pedidos >/dev/null
RUN_ID=$(airflow dags list-runs cdc_pedidos -o json | jq -r 'sort_by(.run_after) | .[-1].run_id')
grep -h 'pedidos_cdc\]' $AIRFLOW_HOME/logs/dag_id=cdc_pedidos/run_id=$RUN_ID/task_id=ler_topico/attempt=1.log | jq -r '.event'

```

Output esperado:
```
[pedidos_cdc] 11 eventos novos; bronze com 15534 eventos; marca d'agua (hora do evento) 2026-11-30T01:06:52.931000 UTC
```

Os pedidos do período parado chegaram todos (a quantidade depende de quanto tempo o conector ficou pausado). O Debezium guarda no Kafka a posição em que parou no binlog e continua dali. É o mesmo princípio do Triggerer da seção 9.b: o estado da espera fica num lugar durável, e não na memória de um processo.

Ao terminar, pause o micro-lote, que roda a cada 10 minutos:

```sh
# 15.e.3
airflow dags pause cdc_pedidos >/dev/null

```

## 16. Full, delta ou CDC?

| | Full | Delta (por `atualizado_em`) | CDC |
|---|---|---|---|
| O que lê | A tabela inteira | Linhas com `atualizado_em` na janela | Cada alteração, pelo log do banco |
| Custo na origem | Alto em tabelas grandes | Uma consulta com filtro (precisa de índice na coluna) | Quase nenhum: lê o log |
| Deleções | Somem do snapshot seguinte | **Não vê** | Vê (`op=d`) |
| Estados intermediários | Não vê | Não vê | Vê todos |
| Histórico ("como estava no dia X") | Só se o snapshot do dia X foi guardado | Só a versão mais recente | Reconstrói qualquer dia desde o registro do conector (antes dele, só o estado do snapshot) |
| Bom para | Tabelas pequenas, cadastros | Tabelas grandes com coluna de alteração confiável | Tabelas que mudam muito e cujo histórico importa |

**O dia fechado é uma decisão.** Arquivo que chega, janela de extração que termina, marca d'água que passa da meia-noite: cada fonte tem o seu critério, e a tolerância a atrasos troca completude por pontualidade.

**Particione por dia de negócio, no fuso do negócio.** As datas ficam em UTC; o dia D-1 é o de São Paulo. A chave de partição (`AAAA-MM-DD`) é a mesma nas três fontes e no relatório, e é por ela que o Airflow casa as entregas e que você reprocessa (`airflow dags clear --partition-key`).

**Dado atrasado é rotina.** Margem no delta, tolerância no CDC e reprocessamento idempotente (upsert, sobrescrita da partição, `DELETE` + `INSERT`) tornam o atraso um reprocessamento, e não um incidente.

---

## Desafio 6: o relatório de anteontem

O time comercial pede o relatório de recusados de **anteontem**: o dia anterior ao D-1 desta parte. Nenhum DAG processou esse dia, porque, com `catchup=False`, cada ingestão só criou a execução mais recente. O gerador tem o histórico desde 7 dias antes do dia zero, então os dados estão lá, nas três fontes.

O dia que o comercial quer, a partir do dia zero das fontes:

```sh
# D6.1
DIA2=$(date -d "$(gerador status | awk '/Dia zero/ {print $3}') -2 days" +%F)
echo "$DIA2"

```

**O que entregar:** o relatório de `$DIA2` publicado, com o CSV em `~/project/relatorios/` e as linhas na tabela `recusados_d1`, **sem mudar nenhum DAG**: só operando o Airflow pela CLI.

O verificador confere as execuções das três fontes e do relatório para essa partição, e os números do relatório. Como os dias anteriores ao dia zero têm sempre os mesmos dados, os totais são os mesmos para todos.

```sh
# D6.2
curl -sS https://raw.githubusercontent.com/labzinho/airflow-orchestration-demo/main/scripts/desafio.py | python3 - 6

```

Output esperado:
```
Verificando o desafio 6

Fontes
  ✓ gerador respondendo em fontes:8090
  · dia zero 2026-11-29; D-2 = 2026-11-27, com 101 pagamentos recusados legítimos na origem

As três fontes da partição 2026-11-27
  ✓ clientes (full): ingestao_clientes com a partição 2026-11-27 em success
  ✓ pagamentos (delta): ingestao_pagamentos com a partição 2026-11-27 em success
  ✓ pedidos (CDC, fechamento do dia): pedidos_estado com a partição 2026-11-27 em success

O relatório
  ✓ relatorio_recusados da partição 2026-11-27 em success
  ✓ recusados_d1 de 2026-11-27: 101 pedidos, R$ 117970.00
  ✓ /home/barbosa/project/relatorios/recusados-2026-11-27.csv gravado
  ✓ o CSV tem os 101 pedidos

Desafio 6 concluído!
```

<details>
<summary>Dicas (abra só se travar)</summary>

- `airflow dags clear --partition-key` (seção 15) só refaz execuções que **já existem**. Para criar a de um dia que nunca rodou, veja `airflow backfill create --help`: em DAGs particionados, as datas do backfill viram chaves de partição.
- Se o backfill disser que criou 0 execuções, as datas são **instantes** no fuso do DAG (`--to-date 2026-11-27` é a meia-noite desse dia). Compare com o horário de cada ingestão.
- O relatório não se dispara à mão: ele roda quando as três fontes publicam a **mesma** partição (seção 14.a).
- O fechamento dos pedidos depende da marca d'água: para anteontem, ela já passou há muito tempo.

</details>

Solução possível: [`desafios/gabarito/desafio_6.sh`](desafios/gabarito/desafio_6.sh). Repare que ela não muda nenhuma linha de código: reprocessar um dia, numa plataforma bem desenhada, é **operação**, não desenvolvimento.

---

# Apêndices

## A. Referência rápida de comandos

### Serviços do laboratório

| Comando | Descrição |
|---|---|
| `svc-status` | Estado dos serviços (postgres, spark-master, spark-worker, api-server, scheduler, dag-processor, triggerer) |
| `svc-stop <serviço>` / `svc-start <serviço>` / `svc-restart <serviço>` | Para, inicia ou reinicia um serviço (`all` para todos) |
| `aguardar-dag <dag_id>` | Espera o DAG ser registrado e as execuções terminarem; mostra o estado de cada uma |
| `cat /var/log/lab/<serviço>.log` | Log de um serviço |

### Airflow CLI

| Comando | Descrição |
|---|---|
| `airflow dags list` / `airflow dags list-import-errors` | DAGs registrados / erros de importação |
| `airflow dags unpause <dag>` / `airflow dags pause <dag>` | Liga / desliga o agendamento |
| `airflow dags trigger <dag>` | Dispara uma execução manual |
| `airflow dags test <dag> [data]` | Executa o DAG inteiro num único processo, sem scheduler |
| `airflow dags list-runs <dag>` | Execuções do DAG |
| `airflow tasks list <dag>` | Tasks do DAG |
| `airflow tasks states-for-dag-run <dag> <run_id>` | Estado de cada task de uma execução |
| `airflow tasks render <dag> <task> <data>` | Mostra os templates resolvidos |
| `airflow tasks test <dag> <task> [data]` | Executa uma única task, sem registrar estado |
| `airflow tasks clear <dag> -s <início> -e <fim>` | Limpa task instances para que rodem de novo |
| `airflow backfill create --dag-id <dag> --from-date <d> --to-date <d>` | Cria execuções para um período |
| `airflow connections add/list/delete` | Connections |
| `airflow variables set/get/list` | Variables |
| `airflow pools set/list` | Pools |
| `airflow assets list` | Assets |
| `airflow config get-value <seção> <chave>` | Valor efetivo de uma configuração |
| `airflow dags clear <dag> --partition-key <AAAA-MM-DD> -y` | Reprocessa a execução de uma partição (Parte 6) |

### Desafios

| Comando | Descrição |
|---|---|
| `curl -sS https://raw.githubusercontent.com/labzinho/airflow-orchestration-demo/main/scripts/desafio.py \| python3 - <N>` | Verifica o desafio `N` (1 a 6) |

As soluções possíveis ficam em [`desafios/gabarito`](desafios/gabarito). Elas são uma referência para comparar, não a única resposta certa.

### Fontes (Parte 6)

| Comando | Descrição |
|---|---|
| `configurar-fontes [ip-privado]` | Aponta o nome `fontes` para a instância de fontes e testa as portas 3306, 9092, 8083 e 8090 |
| `gerador status` | Resumo por dia das fontes (pedidos, pagamentos, recusados legítimos, cadastros novos) |
| `gerador cenario --listar` / `gerador cenario <nome> [--dia AAAA-MM-DD]` | Cenários de dados atrasados (padrão: ontem) |
| `mysql -h fontes -u airflow -pairflow` | Cliente MySQL (bancos `crm`, `pagamentos` e `loja`) |
| `kcat -b fontes:9092 -L` / `kcat -b fontes:9092 -t <tópico> -C` | Lista os tópicos do Kafka / lê um tópico |
| `curl http://fontes:8083/connectors/<conector>/status` | Estado de um conector do Kafka Connect (`/pause` e `/resume` com `PUT`) |

## B. Encerrando o ambiente

Ao fim de cada aula, pare a instância: no Console AWS (`us-east-1`), **EC2** > **Instances**, selecione a sua instância **`lab-airflow-orchestration-<data e hora>`** e clique em **Instance state** > **Stop instance**. Quando o laboratório tiver terminado de vez, use **Instance state** > **Terminate instance**.

Na Parte 6, faça o mesmo com a instância **`lab-airflow-fontes-<data e hora>`**.

## C. Troubleshooting

Rode o diagnóstico completo do ambiente:

```sh
curl -sS https://raw.githubusercontent.com/labzinho/airflow-orchestration-demo/main/scripts/check.sh | bash

```

| Sintoma | O que verificar |
|---|---|
| O DAG não aparece na lista | `airflow dags list-import-errors` mostra erros de Python no arquivo; o DAG Processor leva até ~10 s para ver um arquivo novo |
| O DAG aparece, mas nada roda | O DAG está pausado? (`airflow dags unpause <dag>`); o scheduler está `UP` em `svc-status`? |
| Task parada em `scheduled` | Falta slot no Pool ou o Pool não existe (`airflow pools list`), ou o DAG atingiu `max_active_runs` |
| Task parada em `deferred` | O triggerer está `UP`? (seção 9.b) |
| `The conn_id ... isn't defined` | Crie as Connections da seção 4.b |
| A UI do Airflow não abre | `svc-status` e `tail -50 /var/log/lab/api-server.log` |
| `configurar-fontes` mostra ✗ numa porta | A instância de fontes está ligada há mais de 3 minutos? O IP é o **privado** (não o público)? A regra do Security Group para o próprio grupo existe? (o `launch-lab-fontes.sh` a cria) |
| `Unknown host fontes` ou `Name or service not known` | Rode `configurar-fontes <ip-privado>` de novo |
| Sensor `esperar_marca_dagua` sempre em `up_for_reschedule` | O `cdc_pedidos` está despausado? O conector está `RUNNING` (`curl http://fontes:8083/connectors/pedidos-cdc/status`)? |
| O `relatorio_recusados` não dispara | As três fontes publicaram a mesma partição? Veja os eventos de cada Asset em **Assets** na UI |

Para reiniciar todos os serviços (o banco e os seus arquivos são preservados):

```sh
svc-restart all

```

## D. Execução local

Para executar localmente no Docker (cerca de 4 GB de RAM livres), em `amd64` ou `arm64` (Mac com Apple Silicon):

```sh
mkdir airflow-orchestration-demo && cd airflow-orchestration-demo
curl -sSO https://raw.githubusercontent.com/labzinho/airflow-orchestration-demo/main/compose.yaml
docker compose up -d

```

Ou diretamente:

```sh
docker run -d --name airflow-lab -p 8080:8080 -p 8081:8081 -p 9090:9090 -p 8082:8082 --stop-timeout 60 ghcr.io/labzinho/airflow-lab-docker-image:latest

```

Acesse a IDE em `http://localhost:8080`, o Airflow em `http://localhost:8081` e o Spark Master em `http://localhost:9090`.

Para a Parte 6, suba também as fontes (cerca de 1,5 GB a mais), no mesmo diretório do `compose.yaml`:

```sh
docker compose --profile parte6 up -d

```

O container `fontes` fica na mesma rede do `airflow-lab`, que já o encontra pelo nome. Na seção 12.b, rode `configurar-fontes` **sem argumento**: ele só testa as portas.

---

## Parabéns!

Você construiu um pipeline de dados orquestrado de ponta a ponta: agendado por intervalos de dados, testado antes de rodar, reprocessável sem duplicar dados, resiliente a falhas e encadeado a um segundo pipeline pela atualização dos dados. Se fez a Parte 6, também ligou o Airflow a fontes vivas, com carga full, delta e CDC, e fechou um relatório diário que só roda quando as três entregam o mesmo dia. Se resolveu os desafios, escreveu seis pipelines sem roteiro, do primeiro DAG ao reprocessamento de uma partição, e um verificador conferiu cada um. No laboratório [airflow-cluster-administration](https://github.com/labzinho/airflow-cluster-administration), o foco passa a ser o outro lado: operar o Airflow em cluster, com CeleryExecutor, vários schedulers e workers, e o que acontece quando cada componente cai.
