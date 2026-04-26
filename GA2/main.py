import functions_framework
from google.cloud import storage
import logging
import os
from cloudevents.http import CloudEvent

# Configure logging
logging.basicConfig(level=logging.INFO)

@functions_framework.cloud_event
def find_longest_lines(cloud_event: CloudEvent):
    """
    Triggered by a file upload to GCS.
    """

    data = cloud_event.data

    bucket_name = data["bucket"]
    file_name = data["name"]

    # Avoid re-processing result files
    if file_name.endswith("_longest_lines.txt"):
        logging.info(f"Skipping result file: {file_name}")
        return

    logging.info(f"Processing file: {file_name} from bucket: {bucket_name}")

    storage_client = storage.Client()
    bucket = storage_client.bucket(bucket_name)
    blob = bucket.blob(file_name)

    # Download file contents
    content = blob.download_as_text()

    lines = content.splitlines()

    if not lines:
        logging.info("File is empty.")
        return

    # Find max line length
    max_length = max(len(line) for line in lines)

    # Find all lines with max length
    longest_lines = [line for line in lines if len(line) == max_length]

    logging.info(f"Longest line length: {max_length}")
    logging.info(f"Number of longest lines: {len(longest_lines)}")

    for line in longest_lines:
        logging.info(f"Longest line: {line}")

    # Prepare result text
    result_text = (
        f"Original file: {file_name}\n"
        f"Longest line length: {max_length}\n"
        f"Number of longest lines: {len(longest_lines)}\n\n"
        "Longest line(s):\n"
        + "\n".join(longest_lines)
    )

    # Save results back to GCS
    result_blob_name = f"{file_name}_longest_lines.txt"
    result_blob = bucket.blob(result_blob_name)
    result_blob.upload_from_string(result_text)

    logging.info(f"Results saved to {result_blob_name}")
