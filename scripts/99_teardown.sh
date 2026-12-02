#!/usr/bin/env bash
# Deletes EVERYTHING this project created on AWS (bucket, job, tables, workgroup, budget).
# Run it only after downloading results.csv. Usage: bash scripts/99_teardown.sh
set -euo pipefail
STACK="${STACK:-datalake-perf}"
REGION="${AWS_REGION:-us-east-1}"

BUCKET=$(aws cloudformation describe-stacks --region "$REGION" --stack-name "$STACK" \
  --query "Stacks[0].Outputs[?OutputKey=='BucketName'].OutputValue" --output text)

read -r -p "This deletes s3://$BUCKET and stack $STACK. Type DELETE to confirm: " OK
[ "$OK" = "DELETE" ] || { echo "Cancelled."; exit 1; }

aws s3 rm "s3://$BUCKET" --recursive --region "$REGION"
aws cloudformation delete-stack --stack-name "$STACK" --region "$REGION"
aws cloudformation wait stack-delete-complete --stack-name "$STACK" --region "$REGION"
echo "Everything removed."
