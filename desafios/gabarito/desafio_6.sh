#!/bin/bash
# Gabarito do Desafio 6: o relatorio de D-2 (dia zero - 2), sem mudar codigo, so operando o Airflow.
DIA2=$(date -d "$(gerador status | awk '/Dia zero/ {print $3}') -2 days" +%F)

# A particao de D-2 nunca rodou: com catchup=False, as ingestoes so criaram a mais recente.
# 'dags clear --partition-key' so refaz execucoes que existem; o backfill cria as que faltam.
# Em DAGs particionados, as datas do backfill sao as chaves de particao (o fim e inclusivo).
for dag in ingestao_clientes ingestao_pagamentos pedidos_estado; do
    airflow backfill create --dag-id "$dag" --from-date "$DIA2" --to-date "$DIA2" 2>&1 | grep -c 'Created backfill Dag run'
done

# O relatorio nao e disparado a mao: ele roda quando as tres fontes publicam a particao DIA2
sleep 30
aguardar-dag relatorio_recusados
