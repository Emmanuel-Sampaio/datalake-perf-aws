#!/usr/bin/env bash
# Creates the infrastructure (S3, IAM, Glue, Athena, budget alert) and uploads the job.
# Usage: bash scripts/01_setup.sh you@example.com
set -euo pipefail
cd "$(dirname "$0")/.."

EMAIL="${1:?pass the e-mail for the budget alerts: bash scripts/01_setup.sh you@example.com}"
STACK="${STACK:-datalake-perf}"
REGION="${AWS_REGION:-us-east-1}"

echo ">> Creating/updating stack $STACK in $REGION (takes 1-2 min)..."
aws cloudformation deploy \
  --region "$REGION" \
  --stack-name "$STACK" \
  --template-file infra/template.yaml \
  --capabilities CAPABILITY_IAM \
  --parameter-overrides AlertEmail="$EMAIL" BudgetLimitUSD=50 \
  --no-fail-on-empty-changeset

BUCKET=$(aws cloudformation describe-stacks --region "$REGION" --stack-name "$STACK" \
  --query "Stacks[0].Outputs[?OutputKey=='BucketName'].OutputValue" --output text)

echo ">> Uploading the Glue job script to s3://$BUCKET/scripts/"
aws s3 cp glue/etl_job.py "s3://$BUCKET/scripts/etl_job.py" --region "$REGION"

echo
echo "Done. Bucket: $BUCKET"
