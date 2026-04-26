import base64
from google.cloud import storage

def sub_process_file(event, context):
    """Triggered by Pub/Sub message."""
    # Decode the Pub/Sub message
    pubsub_message = base64.b64decode(event['data']).decode('utf-8')
    bucket_name, file_name = pubsub_message.split('|')
    
    client = storage.Client()
    bucket = client.bucket(bucket_name)
    blob = bucket.blob(file_name)
    
    # 1. Read file content
    content = blob.download_as_text()
    lines = content.splitlines()
    
    # 2. Find longest lines (handling ties)
    if not lines: return
    max_len = max(len(line) for line in lines)
    longest_lines = [line for line in lines if len(line) == max_len]
    
    # 3. Format output
    output_content = (
        f"Subscriber: Cloud_Function\n"
        f"Input File: {file_name}\n"
        f"Max Length: {max_len}\n"
        f"Longest Lines:\n" + "\n".join(longest_lines)
    )
    
    print(output_content) # Log to console
    
    # 4. Save to GCS
    output_blob = bucket.blob(f"output/cf_result_{file_name}")
    output_blob.upload_from_string(output_content)
