#!/bin/bash

# Configuration
PROJECT_ID=$(gcloud config get-value project)
BUCKET_NAME="bigdataiitm-22f3002680-us-central"
CLUSTER_NAME="spark-cluster"
REGION="us-central1"

echo "Preparing GCS Bucket..."
gsutil mb -l ${REGION} gs://${BUCKET_NAME} || echo "Bucket already exists"

echo "Uploading data and script..."
# Assumes click_analysis.py and sample_clicks.txt are in the current directory
gsutil cp sample_clicks.txt gs://${BUCKET_NAME}/input/
gsutil cp click_analysis.py gs://${BUCKET_NAME}/scripts/

echo "Creating Dataproc Cluster..."
gcloud dataproc clusters create ${CLUSTER_NAME} \
    --region=${REGION} \
    --single-node \
    --master-machine-type=n1-standard-2 \
    --image-version=2.0-debian10

echo "Submitting PySpark Job..."
gcloud dataproc jobs submit pyspark gs://${BUCKET_NAME}/scripts/click_analysis.py \
    --cluster=${CLUSTER_NAME} \
    --region=${REGION}

echo "Fetching Results..."
gsutil cat gs://${BUCKET_NAME}/output/df_results/*.csv

echo "Job Complete!!"
