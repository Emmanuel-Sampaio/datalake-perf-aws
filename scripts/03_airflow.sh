#!/usr/bin/env bash
# Starts Airflow 2.10.5 locally (Docker), with this repository as the DAGs folder
# and your AWS credentials mounted read-only.
# Usage: bash scripts/03_airflow.sh      -> UI at http://localhost:8080
set -euo pipefail
cd "$(dirname "$0")/.."

USER_OPT=()
# On Linux, run with your UID so the container can read ~/.aws (mode 600).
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

echo "Waiting for Airflow to start (1-2 min)..."
for _ in $(seq 1 60); do
  if docker exec datalake-airflow test -f /opt/airflow/standalone_admin_password.txt 2>/dev/null; then
    echo "UI: http://localhost:8080   user: admin"
    echo -n "password: "; docker exec datalake-airflow cat /opt/airflow/standalone_admin_password.txt; echo
    exit 0
  fi
  sleep 5
done
echo "Still starting. See: docker logs -f datalake-airflow"
