#!/usr/bin/env bash
# Sobe o Airflow 2.10.5 localmente (Docker), com este repositório como pasta de DAGs
# e as credenciais da AWS do seu computador (somente leitura).
# Uso: bash scripts/03_airflow.sh      -> UI em http://localhost:8080
set -euo pipefail
cd "$(dirname "$0")/.."

USER_OPT=()
# No Linux, roda com o seu UID para conseguir ler ~/.aws (permissão 600).
[ "$(uname -s)" = "Linux" ] && USER_OPT=(--user "$(id -u):0")

docker rm -f datalake-airflow >/dev/null 2>&1 || true
docker run -d --name datalake-airflow -p 8080:8080 ${USER_OPT[@]+"${USER_OPT[@]}"} \
  -v "$PWD":/opt/airflow/dags \
  -v "$HOME/.aws":/home/airflow/.aws:ro \
  -e AWS_DEFAULT_REGION="${AWS_REGION:-us-east-1}" \
  -e AWS_PROFILE="${AWS_PROFILE:-default}" \
  -e DATALAKE_BUDGET="${DATALAKE_BUDGET:-45}" \
  -e AIRFLOW__CORE__LOAD_EXAMPLES=False \
  apache/airflow:2.10.5 standalone

echo "Aguardando o Airflow iniciar (1-2 min)..."
for _ in $(seq 1 60); do
  if docker exec datalake-airflow test -f /opt/airflow/standalone_admin_password.txt 2>/dev/null; then
    echo "UI: http://localhost:8080   usuário: admin"
    echo -n "senha: "; docker exec datalake-airflow cat /opt/airflow/standalone_admin_password.txt; echo
    exit 0
  fi
  sleep 5
done
echo "Ainda iniciando. Veja: docker logs -f datalake-airflow"
