from pyspark.sql import SparkSession
from pyspark.sql.functions import col, from_json, current_timestamp
from pyspark.sql.types import StructType, StructField, StringType, DoubleType

KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC = "pokemon_raw_cards"

HDFS_OUTPUT_PATH = "hdfs://master:9000/demo/kafka_to_hdfs"
HDFS_CHECKPOINT_PATH = "hdfs://master:9000/demo/checkpoints/kafka_to_hdfs"

spark = (
    SparkSession.builder
    .appName("PokemonDemo-Kafka-to-HDFS")
    .getOrCreate()
)

spark.sparkContext.setLogLevel("WARN")

# Define a simple JSON schema
schema = StructType([
    StructField("card_name", StringType()),
    StructField("price", DoubleType()),
    StructField("currency", StringType())
])

# 1) Read raw stream from Kafka
df_raw = (
    spark.readStream
    .format("kafka")
    .option("kafka.bootstrap.servers", KAFKA_BOOTSTRAP)
    .option("subscribe", TOPIC)
    .option("startingOffsets", "earliest")
    .load()
)

# 2) Parse JSON in value column
df_parsed = (
    df_raw
    .selectExpr("CAST(value AS STRING) as json_str")
    .select(from_json(col("json_str"), schema).alias("data"))
    .select("data.*")
    .withColumn("ingest_ts", current_timestamp())
)

# 3) Write to HDFS as Parquet
query = (
    df_parsed
    .writeStream
    .format("parquet")
    .option("path", HDFS_OUTPUT_PATH)
    .option("checkpointLocation", HDFS_CHECKPOINT_PATH)
    .outputMode("append")
    .start()
)

query.awaitTermination()
