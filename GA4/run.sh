#!/bin/bash

# Configuration
PROJECT_ID=$(gcloud config get-value project)
BUCKET_NAME="bigdataiitm-22f3002680-us-central"
CLUSTER_NAME="spark-cluster-2"
REGION="asia-south1"


echo "Preparing GCS Bucket..."
gsutil mb -l ${REGION} gs://${BUCKET_NAME} || echo "Bucket already exists"

echo "Uploading script..."
gsutil cp assignment_4.py gs://${BUCKET_NAME}/scripts/

echo "Submitting PySpark Job to Dataproc..."
gcloud dataproc jobs submit pyspark gs://${BUCKET_NAME}/scripts/assignment_4.py \
    --cluster=${CLUSTER_NAME} \
    --region=${REGION}

echo "Complete!!"
