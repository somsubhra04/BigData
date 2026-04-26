import time
import os
from google.cloud import pubsub_v1, storage

# --- CONFIGURATION ---
PROJECT_ID = "sinuous-set-487713-v9"
# Change to "local-sub" when running on local machine
SUBSCRIPTION_ID = "vm-sub" 

def process_and_upload(bucket_name, file_name, sub_label):
    client = storage.Client()
    bucket = client.bucket(bucket_name)
    blob = bucket.blob(file_name)
    
    lines = blob.download_as_text().splitlines()
    if not lines: return
    
    max_len = max(len(line) for line in lines)
    longest_lines = [line for line in lines if len(line) == max_len]
    
    result = (f"Subscriber: {sub_label}\n"
              f"File: {file_name}\n"
              f"Max Length: {max_len}\n"
              f"Content:\n" + "\n".join(longest_lines))
    
    print("\n--- NEW MESSAGE PROCESSED ---")
    print(result)
    
    # Upload result
    out_blob = bucket.blob(f"output/{sub_label}_{file_name}")
    out_blob.upload_from_string(result)

def callback(message):
    data = message.data.decode("utf-8")
    bucket_name, file_name = data.split("|")
    process_and_upload(bucket_name, file_name, SUBSCRIPTION_ID)
    message.ack()

subscriber = pubsub_v1.SubscriberClient()
sub_path = subscriber.subscription_path(PROJECT_ID, SUBSCRIPTION_ID)

print(f"Listening for messages on {SUBSCRIPTION_ID}...")
streaming_pull = subscriber.subscribe(sub_path, callback=callback)

try:
    streaming_pull.result()
except KeyboardInterrupt:
    streaming_pull.cancel()
