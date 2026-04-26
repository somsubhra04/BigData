import pandas as pd
from google.cloud import storage
from io import StringIO
import functions_framework

# Use the decorator to ensure it listens correctly
@functions_framework.cloud_event
def analyze_station_results(cloud_event):
    # Extract data from the cloud event
    data = cloud_event.data
    bucket_name = data['bucket']
    file_name = data['name']

    # Filter for the specific CSV result file
    if "output_results" in file_name and file_name.endswith(".csv"):
        try:
            storage_client = storage.Client()
            bucket = storage_client.bucket(bucket_name)
            blob = bucket.blob(file_name)
            
            # Read CSV
            csv_data = blob.download_as_text()
            df = pd.read_csv(StringIO(csv_data))

            if not df.empty:
                # Get station with highest average
                top_avg_station = df.loc[df['avg_stop'].idxmax()]
                
                print(f"File processed: {file_name}")
                print(f"Station with Highest Average Stop: {top_avg_station['Station Name']}")
                print(f"Average Duration: {top_avg_station['avg_stop']} mins")
        except Exception as e:
            print(f"Error processing file: {e}")
