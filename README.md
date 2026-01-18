# Pokémon Big Data Pipeline (Azure)

End-to-end Big Data pipeline deployed on an Azure master–worker VM cluster.

**Flow (final MVP):**  
pokemontcg.io API → Kafka (`pokemon_raw_cards`) → Spark Structured Streaming → HDFS (Parquet) → Spark batch load → Postgres/TimescaleDB → Grafana

---

## Tech stack
- Azure VMs (master/worker)
- Apache Kafka
- Apache Spark (Structured Streaming)
- Hadoop HDFS
- PostgreSQL 16 + TimescaleDB
- Grafana
- Python (producer + utilities)

---

## Architecture (high level)
1) **Ingestion**: Python producer calls pokemontcg.io and publishes JSON events to Kafka topic `pokemon_raw_cards`  
2) **Streaming**: Spark reads Kafka and writes a flattened Parquet dataset into HDFS  
3) **Serving layer**: Spark batch job loads Parquet from HDFS into Postgres table `pokemon_prices`  
4) **Visualization**: Grafana reads Postgres and displays a dashboard (time series + latest ingested cards)

---

## Project structure
- `stream_kafka_demo_to_hdfs.py`  
  Spark streaming job: Kafka → HDFS Parquet  
  Writes to:
  - `hdfs://master:9000/demo/kafka_to_hdfs`
  - checkpoint: `hdfs://master:9000/demo/checkpoints/kafka_to_hdfs`

- `pokemon_apis/pokemontcg_producer.py`  
  API producer: pokemontcg.io → Kafka (unique cards using pagination + local page state)

- `load_hdfs_to_postgres.py`  
  Spark batch load: HDFS Parquet → Postgres (`pokemon.pokemon_prices`)

- `spark_etl_tcgdex.py`  
  ETL script (curation/analytics layer) aligned with the flattened schema

- `pokemon_setup_script.sh`  
  Setup helper script (paths/commands used during deployment)

---

## How to run (master VM)

### 0) Prerequisites
Kafka + HDFS + Spark must be installed and running on the master node.

Kafka topic used:
- `pokemon_raw_cards`

HDFS folders used:
```bash
hdfs dfs -mkdir -p /demo/kafka_to_hdfs
hdfs dfs -mkdir -p /demo/checkpoints/kafka_to_hdfs
