import sys
import hashlib
from pyspark.sql import SparkSession
from pyspark.ml.classification import DecisionTreeClassificationModel

if __name__ == "__main__":
    model_path = sys.argv[1]
    input_path = sys.argv[2]

    spark = SparkSession.builder.appName("InferenceJob").getOrCreate()

    # Load Model
    model = DecisionTreeClassificationModel.load(model_path)

    # Load Test Data
    test_data = spark.read.format("libsvm") \
        .option("numFeatures", "51") \
        .load(input_path)

    # Predict
    predictions = model.transform(test_data)

    predictions.select("label", "prediction").show()

    # Stable output path
    file_hash = hashlib.md5(input_path.encode()).hexdigest()
    output_path = f"gs://bigdataiitm-22f3002680-us-central/results/output_{file_hash}"

    predictions.select("label", "prediction") \
        .write.mode("overwrite").csv(output_path)

    print(f"Results written to {output_path}")

    spark.stop()
