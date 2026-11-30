#!/usr/bin/env bash
# ==============================================================================
# Provisionamento da instância de FONTES - Parte 6 do Laboratório Airflow Orchestration Demo
# MySQL 8.4 + Kafka 4.3 + Kafka Connect/Debezium + gerador de dados
# Autor: Prof. Barbosa
# Repositório: https://github.com/labzinho/airflow-orchestration-demo
#
# Pré-requisito: a instância do Airflow (launch-lab.sh) já existe. A instância de fontes
# é criada na mesma subnet e no mesmo Security Group, e as portas das fontes ficam abertas
# só para as instâncias desse grupo (nunca para a internet).
# ==============================================================================

set -euo pipefail

# Tag da imagem das fontes. Para testar uma branch da imagem, troque pelo nome da
# branch (o CI publica uma tag com esse nome) ou exporte IMAGE_TAG antes.
IMAGE_TAG="${IMAGE_TAG:-latest}"

export AWS_PAGER=""

RED='\033[0;31m'
GREEN='\033[0;32m'
YELLOW='\033[1;33m'
BLUE='\033[0;34m'
CYAN='\033[0;36m'
BOLD='\033[1m'
NC='\033[0m'

echo -e "${CYAN}${BOLD}"
echo "==================================================================="
echo "   LABORATÓRIO AIRFLOW - PARTE 6: INSTÂNCIA DE FONTES              "
echo "   MySQL + Kafka + Debezium + gerador de dados                     "
echo "==================================================================="
echo -e "${NC}"

# ------------------------------------------------------------------------------
# 1. Instância do Airflow (de onde vêm a subnet e o Security Group)
# ------------------------------------------------------------------------------
echo -e "${BLUE}[1/5] Localizando a instância do Airflow...${NC}"
AWS_REGION=$(aws ec2 describe-availability-zones --query 'AvailabilityZones[0].RegionName' --output text 2>/dev/null || echo "${AWS_REGION:-${AWS_DEFAULT_REGION:-us-east-1}}")
echo -e "  -> Região detectada: ${BOLD}${AWS_REGION}${NC}"

# A mais recente das instâncias do laboratório que não foram encerradas
read -r PLAT_NAME PLAT_ID SUBNET_ID SG_ID PLAT_STATE < <(aws ec2 describe-instances \
    --region "${AWS_REGION}" \
    --filters "Name=tag:Name,Values=lab-airflow-orchestration*" "Name=instance-state-name,Values=pending,running,stopping,stopped" \
    --query "reverse(sort_by(Reservations[].Instances[], &LaunchTime))[0].[Tags[?Key=='Name']|[0].Value,InstanceId,SubnetId,SecurityGroups[0].GroupId,State.Name]" \
    --output text 2>/dev/null || true)

if [ -z "${PLAT_ID:-}" ] || [ "${PLAT_ID}" == "None" ]; then
    echo -e "${RED}[ERRO] Nenhuma instância 'lab-airflow-orchestration-*' encontrada em ${AWS_REGION}.${NC}"
    echo -e "${RED}       Crie primeiro a instância do Airflow com o launch-lab.sh (seção 'O ambiente' do README).${NC}"
    exit 1
fi
echo -e "  -> Instância do Airflow: ${BOLD}${PLAT_NAME}${NC} (${PLAT_ID}, ${PLAT_STATE})"
echo -e "  -> Subnet: ${BOLD}${SUBNET_ID}${NC}   Security Group: ${BOLD}${SG_ID}${NC}"

# ------------------------------------------------------------------------------
# 2. Tráfego entre as instâncias do laboratório
# ------------------------------------------------------------------------------
echo -e "\n${BLUE}[2/5] Liberando o tráfego entre as instâncias do Security Group...${NC}"
# Regra que aceita conexões vindas do próprio grupo: o Airflow e o Spark chegam ao MySQL (3306),
# ao Kafka (9092), ao Kafka Connect (8083) e ao gerador (8090) pelo IP privado
aws ec2 authorize-security-group-ingress \
    --region "${AWS_REGION}" \
    --group-id "${SG_ID}" \
    --ip-permissions "IpProtocol=tcp,FromPort=0,ToPort=65535,UserIdGroupPairs=[{GroupId=${SG_ID},Description=lab-airflow-entre-instancias}]" \
    >/dev/null 2>&1 || true
echo -e "  -> Regra de entrada: TCP de qualquer instância do grupo ${SG_ID}"

# ------------------------------------------------------------------------------
# 3. AMI (Ubuntu Server 24.04 LTS amd64) e tipo de instância
# ------------------------------------------------------------------------------
echo -e "\n${BLUE}[3/5] Consultando a AMI do Ubuntu Server 24.04 LTS...${NC}"
AMI_ID=$(aws ssm get-parameter \
    --region "${AWS_REGION}" \
    --name "/aws/service/canonical/ubuntu/server/24.04/stable/current/amd64/hvm/ebs-gp3/ami-id" \
    --query "Parameter.Value" \
    --output text 2>/dev/null || true)
if [ -z "${AMI_ID}" ] || [ "${AMI_ID}" == "None" ]; then
    echo -e "${RED}[ERRO] Falha ao recuperar o ID da AMI via SSM Parameter Store.${NC}"
    exit 1
fi
echo -e "  -> AMI: ${BOLD}${AMI_ID}${NC}"

# As fontes usam cerca de 1,5 GB: 4 GB de RAM bastam (a subnet já oferece a família t3)
INSTANCE_TYPE="t3.medium"
SUBNET_AZ=$(aws ec2 describe-subnets --region "${AWS_REGION}" --subnet-ids "${SUBNET_ID}" \
    --query "Subnets[0].AvailabilityZone" --output text)
OFERTA=$(aws ec2 describe-instance-type-offerings --region "${AWS_REGION}" --location-type availability-zone \
    --filters "Name=instance-type,Values=${INSTANCE_TYPE}" "Name=location,Values=${SUBNET_AZ}" \
    --query "InstanceTypeOfferings[0].InstanceType" --output text 2>/dev/null || true)
if [ "${OFERTA}" != "${INSTANCE_TYPE}" ]; then
    INSTANCE_TYPE="t2.medium"
    echo -e "${YELLOW}  [AVISO] A zona ${SUBNET_AZ} não oferece t3.medium; usando ${INSTANCE_TYPE}.${NC}"
fi
echo -e "  -> Tipo de instância: ${BOLD}${INSTANCE_TYPE}${NC} (zona ${SUBNET_AZ})"

# ------------------------------------------------------------------------------
# 4. Lançamento da instância de fontes
# ------------------------------------------------------------------------------
echo -e "\n${BLUE}[4/5] Lançando a instância de fontes...${NC}"
INSTANCE_TAG_NAME="lab-airflow-fontes-$(TZ=America/Sao_Paulo date +%Y-%m-%d_%H_%M_%S)"

PREVIOUS=$(aws ec2 describe-instances \
    --region "${AWS_REGION}" \
    --filters "Name=tag:Name,Values=lab-airflow-fontes*" "Name=instance-state-name,Values=pending,running,stopping,stopped" \
    --query "Reservations[].Instances[].[Tags[?Key=='Name']|[0].Value,InstanceId,State.Name,PrivateIpAddress]" \
    --output text 2>/dev/null || true)
if [ -n "${PREVIOUS}" ]; then
    echo -e "${YELLOW}  [AVISO] Instâncias de fontes de execuções anteriores (não serão alteradas):${NC}"
    echo "${PREVIOUS}" | sed 's/^/       /'
    echo -e "${YELLOW}  Para continuar numa delas, religue-a no Console EC2 em vez de criar outra.${NC}"
fi

USER_DATA_SCRIPT='#!/bin/bash
export HOME=/root
export DEBIAN_FRONTEND=noninteractive
apt-get update -y
apt-get install -y docker.io
systemctl start docker
systemctl enable docker
usermod -aG docker ubuntu

# IP privado (IMDSv2): o Kafka e o Kafka Connect anunciam esse endereco aos clientes
# da instancia do Airflow. Ele nao muda quando a instancia e parada e religada.
TOKEN=$(curl -s -X PUT "http://169.254.169.254/latest/api/token" -H "X-aws-ec2-metadata-token-ttl-seconds: 300")
PRIVATE_IP=$(curl -s -H "X-aws-ec2-metadata-token: ${TOKEN}" http://169.254.169.254/latest/meta-data/local-ipv4)

docker run -d \
  --name fontes \
  --hostname fontes \
  --restart always \
  --stop-timeout 60 \
  -p 3306:3306 \
  -p 9092:9092 \
  -p 8083:8083 \
  -p 8090:8090 \
  -e FONTES_HOST="${PRIVATE_IP}" \
  ghcr.io/labzinho/airflow-lab-fontes-docker-image:__IMAGE_TAG__
'
USER_DATA_SCRIPT="${USER_DATA_SCRIPT//__IMAGE_TAG__/${IMAGE_TAG}}"

IAM_PROFILE_ARGS=()
if aws iam get-instance-profile --instance-profile-name "LabInstanceProfile" >/dev/null 2>&1; then
    IAM_PROFILE_ARGS=(--iam-instance-profile Name="LabInstanceProfile")
fi
KEY_ARGS=()
if [ -n "${KEY_NAME:-}" ]; then
    KEY_ARGS=(--key-name "${KEY_NAME}")
fi

INSTANCE_ID=$(aws ec2 run-instances \
    --region "${AWS_REGION}" \
    --image-id "${AMI_ID}" \
    --instance-type "${INSTANCE_TYPE}" \
    "${IAM_PROFILE_ARGS[@]}" \
    "${KEY_ARGS[@]}" \
    --subnet-id "${SUBNET_ID}" \
    --security-group-ids "${SG_ID}" \
    --tag-specifications "ResourceType=instance,Tags=[{Key=Name,Value=${INSTANCE_TAG_NAME}}]" \
    --block-device-mappings '[{"DeviceName":"/dev/sda1","Ebs":{"VolumeSize":20,"VolumeType":"gp3","DeleteOnTermination":true}}]' \
    --user-data "${USER_DATA_SCRIPT}" \
    --query "Instances[0].InstanceId" \
    --output text)
echo -e "  -> Instância criada: ${BOLD}${INSTANCE_TAG_NAME}${NC} (${INSTANCE_ID})"

# ------------------------------------------------------------------------------
# 5. Estado e IP privado
# ------------------------------------------------------------------------------
echo -e "\n${BLUE}[5/5] Aguardando a instância atingir o estado 'running'...${NC}"
aws ec2 wait instance-running --region "${AWS_REGION}" --instance-ids "${INSTANCE_ID}"
PRIVATE_IP=$(aws ec2 describe-instances \
    --region "${AWS_REGION}" \
    --instance-ids "${INSTANCE_ID}" \
    --query "Reservations[0].Instances[0].PrivateIpAddress" \
    --output text)

echo -e "\n${GREEN}${BOLD}===================================================================${NC}"
echo -e "${GREEN}${BOLD}                 INSTÂNCIA DE FONTES CRIADA                         ${NC}"
echo -e "${GREEN}${BOLD}===================================================================${NC}"
echo -e " ${BOLD}Instância:${NC}           ${INSTANCE_TAG_NAME} (${INSTANCE_ID})"
echo -e " ${BOLD}IP privado (fontes):${NC} ${CYAN}${BOLD}${PRIVATE_IP}${NC}"
echo -e " ${BOLD}No terminal da IDE:${NC}  ${CYAN}${BOLD}configurar-fontes ${PRIVATE_IP}${NC}"
echo -e "-------------------------------------------------------------------"
echo -e " O Docker leva de 2 a 3 minutos para baixar e subir a imagem."
echo -e " As portas das fontes (3306, 9092, 8083 e 8090) só aceitam conexões"
echo -e " das instâncias do Security Group ${SG_ID}: não ficam abertas na internet."
echo -e "${GREEN}${BOLD}===================================================================${NC}\n"
