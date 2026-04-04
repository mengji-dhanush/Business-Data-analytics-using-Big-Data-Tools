# =====================================
# Kafka + Spark ML Consumer
# =====================================

import os
import sys
import json
import traceback

# ================================
# FORCE PYTHON VERSION
# ================================

PYTHON_PATH = r"C:\Users\mengj\AppData\Local\Programs\Python\Python310\python.exe"

os.environ["PYSPARK_PYTHON"] = PYTHON_PATH
os.environ["PYSPARK_DRIVER_PYTHON"] = PYTHON_PATH

# ================================
# Spark + Hadoop + Java Config
# ================================

os.environ["SPARK_HOME"] = r"C:\spark\spark-3.5.8-bin-hadoop3"
os.environ["HADOOP_HOME"] = r"C:\hadoop\hadoop"
os.environ["JAVA_HOME"] = r"C:\Program Files\Eclipse Adoptium\jdk-8.0.482.8-hotspot"

os.environ["PATH"] = os.path.join(os.environ["JAVA_HOME"], "bin") + os.pathsep + os.environ.get("PATH", "")

sys.path.append(r"C:\spark\spark-3.5.8-bin-hadoop3\python")
sys.path.append(r"C:\spark\spark-3.5.8-bin-hadoop3\python\lib\py4j-0.10.9.7-src.zip")

# ================================
# Imports
# ================================

from pyspark.sql import SparkSession
from pyspark.ml import PipelineModel
from kafka import KafkaConsumer, KafkaProducer

# ================================
# Config
# ================================

KAFKA_BROKER = "localhost:9092"
REVIEWS_TOPIC = "reviews"
RESULTS_TOPIC = "results"

NUMERIC_COLUMNS = [
    "rating", "reviewUsefulCount", "friendCount", "reviewCount",
    "firstCount", "usefulCount", "coolCount", "funnyCount",
    "complimentCount", "tipCount", "fanCount",
    "restaurantRating", "ReviewLength"
]

# ================================
# Start Spark
# ================================

print("\nStarting Spark...\n")

spark = SparkSession.builder \
    .appName("KafkaReviewMLConsumer") \
    .master("local[*]") \
    .config("spark.executor.memory", "2g") \
    .config("spark.driver.memory", "4g") \
    .config("spark.pyspark.python", PYTHON_PATH) \
    .config("spark.pyspark.driver.python", PYTHON_PATH) \
    .getOrCreate()

print("Spark Started")

# ================================
# DEBUG (CHECK PYTHON)
# ================================

print("Driver Python:", sys.executable)

worker_python = spark.sparkContext.parallelize([1]) \
    .map(lambda x: __import__("sys").executable) \
    .collect()

print("Worker Python:", worker_python)

# ================================
# Load Models
# ================================

print("Loading models...")

fake_model = PipelineModel.load("fake_review_gbt_model")
sentiment_model = PipelineModel.load("sentiment_model_svm")

print("Models Loaded")

# ================================
# Kafka Setup
# ================================

consumer = KafkaConsumer(
    REVIEWS_TOPIC,
    bootstrap_servers=KAFKA_BROKER,
    auto_offset_reset="latest",
    group_id="ml-consumer-group",
    value_deserializer=lambda x: json.loads(x.decode("utf-8"))
)

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BROKER,
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
    acks="all"
)

print("Kafka Connected\n")

# ================================
# Processing Loop
# ================================

for message in consumer:

    try:
        data = message.value
        request_id = data.get("request_id", "unknown")
        text = data.get("reviewContent", "").strip()

        if not text:
            continue

        print("\nReview:", text[:80])

        # Build DataFrame
        numeric_values = []
        for col_name in NUMERIC_COLUMNS:
            if col_name == "ReviewLength":
                numeric_values.append(float(len(text)))
            else:
                val = data.get(col_name, 0.0)
                try:
                    numeric_values.append(float(val))
                except:
                    numeric_values.append(0.0)

        row = tuple([text] + numeric_values)
        columns = ["reviewContent"] + NUMERIC_COLUMNS

        df = spark.createDataFrame([row], columns)

        # Fake prediction
        fake_result = fake_model.transform(df)
        fake_pred = int(fake_result.select("prediction").collect()[0][0])
        fake_label = "FAKE" if fake_pred == 1 else "GENUINE"

        # Sentiment prediction
        sentiment_df = spark.createDataFrame([(text,)], ["text"])
        sentiment_result = sentiment_model.transform(sentiment_df)
        sentiment_pred = int(sentiment_result.select("prediction").collect()[0][0])
        sentiment_label = "POSITIVE" if sentiment_pred == 1 else "NEGATIVE"

        result = {
            "request_id": request_id,
            "input": text,
            "fake": fake_label,
            "sentiment": sentiment_label,
            "status": "success"
        }

        producer.send(RESULTS_TOPIC, result)
        producer.flush()

        print("Fake:", fake_label, "| Sentiment:", sentiment_label)

    except Exception as e:
        print("Error:", e)
        traceback.print_exc()