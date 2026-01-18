from pyspark.sql import SparkSession
from pyspark.sql.functions import regexp_replace, split, array_contains, col

def main():
    spark = (
        SparkSession.builder
        .appName("PokemonTCGDexETL")
        .getOrCreate()
    )

    # === 1. Paths ===
    raw_cards_path = "hdfs:///data/pokemon/raw/tcgdex_cards_full_en.csv"
    raw_sets_path = "hdfs:///data/pokemon/raw/tcgdex_sets_en.csv"

    curated_cards_path = "hdfs:///data/pokemon/curated/cards_en"
    curated_sets_path = "hdfs:///data/pokemon/curated/sets_en"
    curated_fire_cards_path = "hdfs:///data/pokemon/curated/cards_fire_en"

    # === 2. Read raw CSVs ===
    cards_full = spark.read.csv(raw_cards_path, header=True, inferSchema=True)
    sets = spark.read.csv(raw_sets_path, header=True, inferSchema=True)

    # === 3. Clean column names for sets and cards ===
    # sets: id/name -> set_id/set_name
    sets2 = (
        sets
        .withColumnRenamed("id", "set_id")
        .withColumnRenamed("name", "set_name")
    )

    # cards: set.id/set.name -> set_id/set_name
    cards2 = (
        cards_full
        .withColumnRenamed("set.id", "set_id")
        .withColumnRenamed("set.name", "set_name")
    )

    # === 4. Build a proper types_array column ===
    # types is a STRING like "['Fire', 'Colorless']"; convert to array.
    cards3 = cards2.withColumn(
        "types_array",
        split(
            regexp_replace("types", "[\\[\\]' ]", ""),  # remove [ ] ' and spaces
            ","
        )
    )

    # === 5. Select a curated set of columns (plus pricing.* if present) ===
    pricing_cols = [c for c in cards3.columns if c.startswith("pricing.")]
    base_cols = [
        "id",
        "localId",
        "name",
        "category",
        "rarity",
        "hp",
        "stage",
        "set_id",
        "set_name",
        "types",
        "types_array",
        "updated"
    ]
    # Only keep columns that actually exist
    base_cols = [c for c in base_cols if c in cards3.columns]

    curated_cards = cards3.select(*base_cols, *pricing_cols)

    # === 6. Derive a Fire-only subset (just as an example mart) ===
    fire_cards = curated_cards.filter(array_contains(col("types_array"), "Fire"))

    # === 7. Write curated tables as Parquet ===
    (
        curated_cards
        .write
        .mode("overwrite")
        .parquet(curated_cards_path)
    )

    (
        sets2
        .write
        .mode("overwrite")
        .parquet(curated_sets_path)
    )

    (
        fire_cards
        .write
        .mode("overwrite")
        .parquet(curated_fire_cards_path)
    )

    print("✅ ETL finished.")
    print("  - Curated cards:", curated_cards_path)
    print("  - Curated sets:", curated_sets_path)
    print("  - Fire cards:", curated_fire_cards_path)

    spark.stop()


if __name__ == "__main__":
    main()
