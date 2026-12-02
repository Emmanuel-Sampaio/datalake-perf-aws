#!/usr/bin/env bash
# Cria a infraestrutura (S3, IAM, Glue, Athena, alerta de orçamento) e envia o job.
# Uso: bash scripts/01_setup.sh seu-email@exemplo.com
set -euo pipefail
cd "$(dirname "$0")/.."

EMAIL="${1:?informe o e-mail para os alertas de orçamento: bash scripts/01_setup.sh voce@email.com}"
STACK="${STACK:-datalake-perf}"
REGION="${AWS_REGION:-us-east-1}"

echo ">> Criando/atualizando a stack $STACK em $REGION (leva 1-2 min)..."
aws cloudformation deploy \
  --region "$REGION" \
  --stack-name "$STACK" \
  --template-file infra/template.yaml \
  --capabilities CAPABILITY_IAM \
  --parameter-overrides AlertEmail="$EMAIL" BudgetLimitUSD=50 \
  --no-fail-on-empty-changeset

BUCKET=$(aws cloudformation describe-stacks --region "$REGION" --stack-name "$STACK" \
  --query "Stacks[0].Outputs[?OutputKey=='BucketName'].OutputValue" --output text)

echo ">> Enviando o script do job Glue para s3://$BUCKET/scripts/"
aws s3 cp glue/etl_job.py "s3://$BUCKET/scripts/etl_job.py" --region "$REGION"

echo
echo "Pronto. Bucket: $BUCKET"
echo "Confirme a inscrição no e-mail 'AWS Notification - Subscription Confirmation' se ele chegar."
