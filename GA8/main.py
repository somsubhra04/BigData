import os
from google.cloud import dataproc_v1 as dataproc

def trigger_dataproc(data, context):
    file_name = data['name']
    bucket_name = data['bucket']

    print(f"File received: {file_name}")

    # Trigger only for test files
    if not file_name.startswith("test/"):
        return

    project_id = "sinuous-set-487713-v9"
    region = "asia-south1"
    cluster_name = "cluster-ae2e"

    client = dataproc.JobControllerClient(
        client_options={'api_endpoint': f'{region}-dataproc.googleapis.com:443'}
    )

    job = {
        'placement': {'cluster_name': cluster_name},
        'pyspark_job': {
            'main_python_file_uri': 'gs://bigdataiitm-22f3002680-us-central/scripts/inference_job.py',
            'args': [
                'gs://bigdataiitm-22f3002680-us-central/models/best_dt_model',
                f'gs://{bucket_name}/{file_name}'
            ]
        }
    }

    try:
        operation = client.submit_job_as_operation(
            project_id=project_id,
            region=region,
            job=job
        )
        print(f"Job submitted: {operation.operation.name}")
    except Exception as e:
        print(f"Error: {e}")
        raise
