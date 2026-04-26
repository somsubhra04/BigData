import functions_framework
from kafka import KafkaProducer
from google.cloud import storage
import time
import json
import pandas as pd
import io
import os
# Read from environment variables set during deployment
KAFKA_BROKER = os.environ.get('KAFKA_BROKER')
BUCKET_NAME = os.environ.get('BUCKET_NAME')
TOPIC = "gec_stream"

FILE_NAME = "input_prod2.csv"

@functions_framework.http
def run_producer(request):
    try:
        # 1. Get data from GCS
        storage_client = storage.Client()
        bucket = storage_client.bucket(BUCKET_NAME)
        blob = bucket.blob(FILE_NAME)
        content = blob.download_as_text()
        df = pd.read_csv(io.StringIO(content))

        # 2. Initialize Kafka Producer
        producer = KafkaProducer(
            bootstrap_servers=[KAFKA_BROKER],
            value_serializer=lambda x: json.dumps(x).encode('utf-8'),
            # Important: Increase timeout for Cloud Functions
            request_timeout_ms=30000 
        )

        # 3. Stream 1000 records in batches of 5 every 5 seconds
        sent_count = 0
        for i in range(0, 1000, 5):
            batch = df.iloc[i:i+5].to_dict(orient='records')
            for record in batch:
                record['source'] = 'CF_Producer'
                producer.send(TOPIC, value=record)
            
            producer.flush() # Ensure messages are sent
            sent_count += 5
            print(f"Sent {sent_count} records")
            time.sleep(5)

        return f"Success: Sent {sent_count} records to Kafka", 200

    except Exception as e:
        print(f"Error: {str(e)}")
        return f"Error: {str(e)}", 500
