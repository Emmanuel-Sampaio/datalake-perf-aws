#!/usr/bin/env bash
# Apaga TUDO o que o trabalho criou na AWS (bucket, job, tabelas, workgroup, orçamento).
# Rode só depois de baixar o results.csv. Uso: bash scripts/99_teardown.sh
set -euo pipefail
STACK="${STACK:-datalake-perf}"
REGION="${AWS_REGION:-us-east-1}"

BUCKET=$(aws cloudformation describe-stacks --region "$REGION" --stack-name "$STACK" \
  --query "Stacks[0].Outputs[?OutputKey=='BucketName'].OutputValue" --output text)

read -r -p "Isto apaga s3://$BUCKET e a stack $STACK. Digite APAGAR para confirmar: " OK
[ "$OK" = "APAGAR" ] || { echo "Cancelado."; exit 1; }

aws s3 rm "s3://$BUCKET" --recursive --region "$REGION"
aws cloudformation delete-stack --stack-name "$STACK" --region "$REGION"
aws cloudformation wait stack-delete-complete --stack-name "$STACK" --region "$REGION"
echo "Tudo removido."
