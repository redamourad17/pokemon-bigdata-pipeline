from pyspark.sql import SparkSession
from pyspark.sql.functions import col

spark = SparkSession.builder.appName("Load-HDFS-to-Postgres").getOrCreate()

df = spark.read.parquet("hdfs://master:9000/demo/kafka_to_hdfs")

# Keep it simple for MVP: only non-null names + prices
df = df.filter(col("card_name").isNotNull() & col("price").isNotNull())

# Optional dedupe (stream can write duplicates)
df = df.dropDuplicates(["card_name", "price", "currency", "ingest_ts"])

jdbc_url = "jdbc:postgresql://localhost:5432/pokemon"
props = {
    "user": "grafana",
    "password": "grafana123",
    "driver": "org.postgresql.Driver",
}

df.write.mode("append").jdbc(jdbc_url, "pokemon_prices", properties=props)

print("Loaded rows:", df.count())
spark.stop()
