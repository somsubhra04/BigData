#!/bin/bash

CLUSTER_NAME="spark-cluster-2"
REGION="us-central1"
ZONES=("us-central1-a" "us-central1-b" "us-central1-c" "us-central1-f")

for ZONE in "${ZONES[@]}"; do
  echo "Trying zone: $ZONE"

  gcloud dataproc clusters create "$CLUSTER_NAME" \
    --region="$REGION" \
    --zone="$ZONE" \
    --single-node \
    --master-machine-type=n1-standard-2 \
    --image-version=2.0-debian10 \
    --quiet

  if [ $? -eq 0 ]; then
    echo "✅ Cluster created successfully in $ZONE"
    exit 0
  else
    echo "❌ Failed in $ZONE, trying next zone..."

    # Cleanup in case partially created
    gcloud dataproc clusters delete "$CLUSTER_NAME" \
      --region="$REGION" \
      --quiet >/dev/null 2>&1
  fi
done

echo "🚫 All zones failed. Try different machine type or region."
exit 1
