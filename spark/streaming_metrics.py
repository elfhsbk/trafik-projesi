import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import (
    avg,
    col,
    count,
    current_timestamp,
    date_format,
    from_json,
    struct,
    to_json,
    to_timestamp,
    window,
)
from pyspark.sql.types import DoubleType, IntegerType, StringType, StructField, StructType

KAFKA_BOOTSTRAP = os.getenv("KAFKA_INTERNAL_BOOTSTRAP", "kafka:9092")
TOPIC_RAW = os.getenv("TOPIC_RAW_TRAFFIC", "traffic.raw")
TOPIC_METRICS = os.getenv("TOPIC_TRAFFIC_METRICS", "traffic.metrics")
WINDOW_DURATION = os.getenv("SPARK_WINDOW_DURATION", "10 seconds")
SLIDE_DURATION = os.getenv("SPARK_SLIDE_DURATION", "5 seconds")
CHECKPOINT_DIR = os.getenv("SPARK_CHECKPOINT_DIR", "/tmp/spark-checkpoints/traffic-metrics")

raw_schema = StructType([
    StructField("event_ts", StringType(), True),
    StructField("sim_time", DoubleType(), True),
    StructField("run_id", StringType(), True),
    StructField("scenario", StringType(), True),
    StructField("control_mode", StringType(), True),
    StructField("seed", IntegerType(), True),
    StructField("junction_id", StringType(), True),
    StructField("queue_length", IntegerType(), True),
    StructField("avg_waiting_time", DoubleType(), True),
    StructField("avg_speed", DoubleType(), True),
    StructField("occupancy", DoubleType(), True),
    StructField("vehicle_count", IntegerType(), True),
    StructField("active_plan", StringType(), True),
])


def main():
    spark = (
        SparkSession.builder
        .appName("TrafficAdaptiveStructuredStreaming")
        .config("spark.sql.shuffle.partitions", "3")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    kafka_df = (
        spark.readStream
        .format("kafka")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("subscribe", TOPIC_RAW)
        .option("startingOffsets", "latest")
        .option("failOnDataLoss", "false")
        .load()
    )

    parsed_df = (
        kafka_df.selectExpr("CAST(value AS STRING) as json_str")
        .select(from_json(col("json_str"), raw_schema).alias("data"))
        .select("data.*")
        .withColumn("event_time", to_timestamp(col("event_ts")))
        .filter(col("junction_id").isNotNull() & col("event_time").isNotNull())
    )

    windowed_metrics = (
        parsed_df
        .withWatermark("event_time", "15 seconds")
        .groupBy(
            window(col("event_time"), WINDOW_DURATION, SLIDE_DURATION),
            col("run_id"),
            col("scenario"),
            col("control_mode"),
            col("seed"),
            col("junction_id"),
        )
        .agg(
            avg("queue_length").alias("avg_queue_length"),
            avg("avg_waiting_time").alias("avg_waiting_time"),
            avg("avg_speed").alias("avg_speed"),
            avg("occupancy").alias("avg_occupancy"),
            count("*").alias("record_count"),
        )
        .select(
            date_format(col("window.start"), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").alias("window_start"),
            date_format(col("window.end"), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").alias("window_end"),
            date_format(current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss.SSS'Z'").alias("ingest_ts"),
            col("run_id"),
            col("scenario"),
            col("control_mode"),
            col("seed"),
            col("junction_id"),
            col("avg_queue_length"),
            col("avg_waiting_time"),
            col("avg_speed"),
            col("avg_occupancy"),
            col("record_count"),
        )
    )

    kafka_out_df = windowed_metrics.select(
        col("junction_id").cast("string").alias("key"),
        to_json(struct(*windowed_metrics.columns)).alias("value"),
    )

    query = (
        kafka_out_df.writeStream
        .format("kafka")
        .outputMode("update")
        .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
        .option("topic", TOPIC_METRICS)
        .option("checkpointLocation", CHECKPOINT_DIR)
        .start()
    )

    query.awaitTermination()


if __name__ == "__main__":
    main()