import base64
import json
from google.cloud import pubsub_v1

# Initialize Publisher
publisher = pubsub_v1.PublisherClient()
PROJECT_ID = "sinuous-set-487713-v9"
TOPIC_ID = "file-upload-topic"
TOPIC_PATH = publisher.topic_path(PROJECT_ID, TOPIC_ID)

def publish_metadata(event, context):
    """Triggered by a change to a Cloud Storage bucket."""
    bucket_name = event['bucket']
    file_name = event['name']

    # Avoid infinite loops: don't process files in the output folder
    if file_name.startswith("output/"):
        return

    # Data to send: "bucket_name|file_name"
    message_str = f"{bucket_name}|{file_name}"
    message_bytes = message_str.encode("utf-8")

    try:
        publish_future = publisher.publish(TOPIC_PATH, data=message_bytes)
        publish_future.result()
        print(f"Published to Pub/Sub: {message_str}")
    except Exception as e:
        print(f"Error publishing: {e}")
