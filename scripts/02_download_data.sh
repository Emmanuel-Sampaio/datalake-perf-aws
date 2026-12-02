#!/usr/bin/env bash
# Copies the NYC Yellow Taxi dataset (Jan/2023 to Dec/2024, ~1.2 GB of Parquet) and the
# taxi zone lookup from the TLC website straight to S3, without writing to disk.
# Source: https://www.nyc.gov/site/tlc/about/tlc-trip-record-data.page
# Usage: bash scripts/02_download_data.sh
set -euo pipefail

STACK="${STACK:-datalake-perf}"
REGION="${AWS_REGION:-us-east-1}"
BASE="https://d37ci6vzurychx.cloudfront.net"
UA="Mozilla/5.0 (datalake-perf academic project)"

BUCKET=$(aws cloudformation describe-stacks --region "$REGION" --stack-name "$STACK" \
  --query "Stacks[0].Outputs[?OutputKey=='BucketName'].OutputValue" --output text)

echo ">> Taxi zone lookup"
curl -fsSL -A "$UA" "$BASE/misc/taxi_zone_lookup.csv" \
  | aws s3 cp - "s3://$BUCKET/raw/zones/taxi_zone_lookup.csv" --region "$REGION"

for Y in 2023 2024; do
  for M in 01 02 03 04 05 06 07 08 09 10 11 12; do
    F="yellow_tripdata_${Y}-${M}.parquet"
    if aws s3 ls "s3://$BUCKET/raw/yellow/$F" --region "$REGION" >/dev/null 2>&1; then
      echo "   already there: $F"; continue
    fi
    echo ">> $F"
    curl -fsSL --retry 3 -A "$UA" "$BASE/trip-data/$F" \
      | aws s3 cp - "s3://$BUCKET/raw/yellow/$F" --region "$REGION"
  done
done

echo
aws s3 ls "s3://$BUCKET/raw/yellow/" --region "$REGION" --summarize --human-readable | tail -2
echo "Expected: 24 objects."
