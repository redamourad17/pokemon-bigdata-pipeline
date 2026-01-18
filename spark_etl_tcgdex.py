from pyspark.sql import SparkSession
from pyspark.sql import functions as F


def main():
    spark = (
        SparkSession.builder
        .appName("PokemonETL-Curated")
        .getOrCreate()
    )

    # === Paths ===
    raw_path = "hdfs://master:9000/demo/kafka_to_hdfs"
    curated_path = "hdfs://master:9000/demo/curated/cards_prices"
    expensive_path = "hdfs://master:9000/demo/curated/cards_expensive"

    # === Read raw parquet ===
    df = spark.read.parquet(raw_path)

    # === Validate expected schema ===
    required = {"card_name", "price", "currency", "ingest_ts"}
    missing = required - set(df.columns)
    if missing:
        raise RuntimeError(
            f"Input parquet schema mismatch. Missing columns: {sorted(missing)}. "
            f"Found columns: {df.columns}"
        )

    # === Basic cleanup / normalization ===
    curated = (
        df.select(
            F.col("card_name").alias("name"),
            F.col("price").cast("double").alias("price"),
            F.upper(F.col("currency")).alias("currency"),
            F.col("ingest_ts").alias("ingest_ts"),
        )
        .withColumn("name", F.trim(F.col("name")))
        .withColumn("ingest_ts", F.to_timestamp("ingest_ts"))
    )

    # Remove junk rows (null names, null/negative prices)
    curated = curated.filter(
        F.col("name").isNotNull() &
        (F.length(F.col("name")) > 0) &
        F.col("price").isNotNull() &
        (F.col("price") >= 0)
    )

    # Add a stable-ish id for the curated dataset (good for downstream joins)
    curated = curated.withColumn(
        "card_id",
        F.sha2(F.concat_ws("||", F.col("name"), F.col("currency")), 256)
    )

    # Optional: basic dedup (keep latest by ingest_ts for same name+currency)
    w = (
        F.window(F.col("ingest_ts"), "365 days")  # just to allow orderBy in a deterministic way
    )
    # simpler dedup: use row_number over partition
    from pyspark.sql.window import Window
    win = Window.partitionBy("card_id").orderBy(F.col("ingest_ts").desc_nulls_last())
    curated = (
        curated.withColumn("rn", F.row_number().over(win))
        .filter(F.col("rn") == 1)
        .drop("rn")
    )

    # === Mart: expensive cards (top prices) ===
    expensive = curated.filter(F.col("price") >= 20)

    # === Write outputs ===
    curated.write.mode("overwrite").parquet(curated_path)
    expensive.write.mode("overwrite").parquet(expensive_path)

    # Small console summary (nice for screenshots)
    total = curated.count()
    exp_count = expensive.count()
    print("✅ ETL finished successfully.")
    print(f"  - Input: {raw_path}")
    print(f"  - Curated rows: {total}")
    print(f"  - Expensive rows (>=20): {exp_count}")
    print(f"  - Curated output: {curated_path}")
    print(f"  - Expensive output: {expensive_path}")

    spark.stop()


if __name__ == "__main__":
    main()
