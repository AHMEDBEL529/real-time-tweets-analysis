import os

import findspark
from pyspark.ml import PipelineModel
from pyspark.sql import SparkSession
import pyspark.sql.functions as F
from pyspark.sql.types import StringType, StructField, StructType, TimestampType

SPARK_HOME = os.getenv("SPARK_HOME")
if SPARK_HOME:
    findspark.init(SPARK_HOME)

KAFKA_BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
INPUT_TOPIC = os.getenv("KAFKA_TOPIC", "tweets")
OUTPUT_TOPIC = os.getenv("KAFKA_OUTPUT_TOPIC", "sentiments")
SPARK_JARS = os.getenv("SPARK_JARS", "")
SENTIMENT_MODEL_PATH = os.getenv(
    "SENTIMENT_MODEL_PATH", "./models/analyze_sentimentdl_use_twitter_en"
)
CHECKPOINT_LOCATION = os.getenv("CHECKPOINT_LOCATION", "./checkpoint")


def build_spark_session() -> SparkSession:
    builder = (
        SparkSession.builder.appName("Spark NLP Tweet Sentiment")
        .master("local[*]")
        .config("spark.driver.memory", "4G")
        .config("spark.driver.maxResultSize", "0")
        .config("spark.kryoserializer.buffer.max", "2000M")
        .config("spark.sql.streaming.forceDeleteTempCheckpointLocation", "true")
        .config(
            "spark.jars.packages",
            "org.apache.spark:spark-sql-kafka-0-10_2.12:3.3.1,"
            "com.johnsnowlabs.nlp:spark-nlp_2.12:4.2.6",
        )
    )
    if SPARK_JARS:
        builder = builder.config("spark.jars", SPARK_JARS)
    return builder.getOrCreate()


def main() -> None:
    spark = build_spark_session()

    raw_stream = (
        spark.readStream.format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("subscribe", INPUT_TOPIC)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    tweet_schema = StructType(
        [
            StructField("text", StringType(), True),
            StructField("created_at", TimestampType(), True),
        ]
    )

    tweets = (
        raw_stream.selectExpr("CAST(value AS STRING)")
        .select(F.from_json(F.col("value"), tweet_schema).alias("value"))
        .select("value.text", "value.created_at")
    )

    nlp_pipeline = PipelineModel.load(SENTIMENT_MODEL_PATH)
    predictions = nlp_pipeline.transform(tweets).select(
        F.expr("sentence_embeddings[0]['result']").alias("document"),
        F.expr("sentiment[0]['result']").alias("sentiment"),
        "created_at",
    )

    windowed_counts = (
        predictions.withWatermark("created_at", "1 minutes")
        .groupBy("sentiment", F.window("created_at", "1 minutes"))
        .count()
        .select("window.start", "window.end", "sentiment", "count")
    )

    query = (
        windowed_counts.selectExpr(
            "CAST(start AS STRING) AS key", "to_json(struct(*)) AS value"
        )
        .writeStream.outputMode("update")
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP_SERVERS)
        .option("topic", OUTPUT_TOPIC)
        .option("checkpointLocation", CHECKPOINT_LOCATION)
        .trigger(processingTime="1 minutes")
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()
