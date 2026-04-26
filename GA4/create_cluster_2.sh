#!/bin/bash

MAX_RETRIES=5
COUNT=0

until [ $COUNT -ge $MAX_RETRIES ]
do
  echo "Attempt $(($COUNT+1))..."

  gcloud dataproc clusters create spark-cluster-2 \
    --region="us-central1" \
    --single-node \
    --master-machine-type=n1-standard-2 \
    --image-version=2.0-debian10

  EXIT_CODE=$?

  if [ $EXIT_CODE -eq 0 ]; then
    echo "Cluster created successfully!"
    break
  fi

  COUNT=$(($COUNT+1))
  echo "Failed attempt $COUNT. Retrying in 10 seconds..."
  sleep 10
done

if [ $COUNT -eq $MAX_RETRIES ]; then
  echo "Failed after $MAX_RETRIES attempts."
  exit 1
fi
