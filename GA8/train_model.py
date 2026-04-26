from pyspark.sql import SparkSession
from pyspark.ml.classification import DecisionTreeClassifier
from pyspark.ml.evaluation import MulticlassClassificationEvaluator
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder

# Initialize Spark
spark = SparkSession.builder.appName("DecisionTreeTuning").getOrCreate()

# Load Data
data = spark.read.format("libsvm") \
    .option("numFeatures", "51") \
    .load("gs://bigdataiitm-22f3002680-us-central/data/MNIST_train.txt")
train_data, val_data = data.randomSplit([0.8, 0.2], seed=42)

# Decision Tree Model
dt = DecisionTreeClassifier(labelCol="label", featuresCol="features")

# ParamGrid for Hyperparam Tuning
paramGrid = (ParamGridBuilder()
             .addGrid(dt.maxDepth, [2, 5, 10, 15])
             .addGrid(dt.maxBins, [16, 32, 64])
	 .addGrid(dt.impurity, ["gini", "entropy"])
             .build())

# CrossValidator
evaluator = MulticlassClassificationEvaluator(metricName="accuracy")
cv = CrossValidator(estimator=dt,
                    estimatorParamMaps=paramGrid,
                    evaluator=evaluator,
                    numFolds=7)

# Train and Select Best Model
print("Starting Cross-Validation...")
cvModel = cv.fit(train_data)
bestModel = cvModel.bestModel

predictions = bestModel.transform(val_data)
accuracy = evaluator.evaluate(predictions)

# Report Best Parameters and Performance
print("-" * 30)
print(f"Validation Accuracy: {accuracy:.4f}")
print(f"Best Max Depth: {bestModel.getOrDefault('maxDepth')}")
print(f"Best Max Bins: {bestModel.getOrDefault('maxBins')}")
print(f"Best Impurity: {bestModel.getOrDefault('impurity')}")
print("-" * 30)

# Save Model to GCS
model_path = "gs://bigdataiitm-22f3002680-us-central/models/best_dt_model"
bestModel.write().overwrite().save(model_path)

spark.stop()
