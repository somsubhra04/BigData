import re
from google.cloud import storage

def analyze_longest_sentences(bucket_name, source_blob_name, destination_blob_name):
    storage_client = storage.Client()
    bucket = storage_client.bucket(bucket_name)
    # 1. Download the file content
    blob = bucket.blob(source_blob_name)
    content = blob.download_as_text()

    # 2. Split by punctuation (Full stops, Exclamation, Question marks)
    # This regex splits by . ! or ? followed by a space or end of string
    sentences = re.split(r'(?<=[.!?])\s+', content.strip())
    # Clean up any leading/trailing whitespace from each sentence
    sentences = [s.strip() for s in sentences if s.strip()]

    if not sentences:
        print("No sentences found in the file.")
        return

    # 3. Find the maximum character length
    max_length = max(len(s) for s in sentences)

    # 4. Filter all sentences matching that length
    longest_sentences = [s for s in sentences if len(s) == max_length]

    # 5. Output to Terminal
    print(f"Analysis Complete.")
    print(f"Maximum Sentence Length: {max_length} characters.")
    print(f"Total Sentences Found: {len(longest_sentences)}")
    print("-" * 20)
    for i, s in enumerate(longest_sentences):
        print(f"Sentence {i+1}: {s}")

    # 6. Save results to GCS
    output_text = "\n".join(longest_sentences)
    output_blob = bucket.blob(destination_blob_name)
    output_blob.upload_from_string(output_text)

    print("-" * 20)
    print(f"Results saved to gs://{bucket_name}/{destination_blob_name}")

if __name__ == "__main__":
    # CONFIGURATION
    BUCKET_NAME = "bigdataiitm-22f3002680"
    INPUT_FILE = "THE-FINAL-PROBLEM_Arthur-Conan-Doyle.txt"
    OUTPUT_FILE = "longest_lines_output.txt"

    analyze_longest_sentences(BUCKET_NAME, INPUT_FILE, OUTPUT_FILE)
