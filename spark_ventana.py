import os
from pyspark.sql import SparkSession
from pyspark.sql.functions import avg, col, from_json, round as spark_round, to_timestamp, window
from pyspark.sql.types import DoubleType, StringType, StructField, StructType

KAFKA_SERVER = os.getenv("KAFKA_SERVER", "localhost:9092")
TOPIC = "alertas-criticas"

spark = (
    SparkSession.builder.appName("TemperaturaMediaVentana")
    .getOrCreate()
)
spark.sparkContext.setLogLevel("WARN")

schema = StructType([
    StructField("sensor_id", StringType(), True),
    StructField("temperatura", DoubleType(), True),
    StructField("timestamp", StringType(), True),
])

df_kafka = (
    spark.readStream.format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_SERVER)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "latest")
    .load()
)

df_eventos = (
    df_kafka.selectExpr("CAST(value AS STRING) AS json_str")
    .select(from_json(col("json_str"), schema).alias("data"))
    .select(
        col("data.sensor_id").alias("sensor_id"),
        col("data.temperatura").alias("temperatura"),
        to_timestamp(col("data.timestamp")).alias("event_time"),
    )
)

df_ventana = (
    df_eventos.withWatermark("event_time", "30 seconds")
    .groupBy(
        window(col("event_time"), "30 seconds", "10 seconds"),
        col("sensor_id"),
    )
    .agg(spark_round(avg("temperatura"), 2).alias("temp_media"))
    .select("window", "sensor_id", "temp_media")
)

query = (
    df_ventana.writeStream.outputMode("update")
    .format("console")
    .option("truncate", False)
    .trigger(processingTime="10 seconds")
    .start()
)

query.awaitTermination()
