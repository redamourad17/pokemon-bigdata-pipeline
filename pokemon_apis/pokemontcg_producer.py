import json
from datetime import datetime, timezone

import requests
from kafka import KafkaProducer

BOOTSTRAP = "localhost:9092"
TOPIC = "pokemon_raw_cards"

producer = KafkaProducer(
    bootstrap_servers=BOOTSTRAP,
    key_serializer=lambda k: k.encode("utf-8"),
    value_serializer=lambda v: json.dumps(v).encode("utf-8"),
)

url = "https://api.pokemontcg.io/v2/cards?pageSize=1"
response = requests.get(url, timeout=30)
response.raise_for_status()

data = response.json()
cards = data.get("data", [])

now = datetime.now(timezone.utc).isoformat()

for card in cards:
    message = {
        "event_time_utc": now,
        "source": "pokemontcg.io",
        "card_id": card.get("id"),
        "card": card
    }
    key = card.get("id", "unknown")
    producer.send(TOPIC, key=key, value=message)
    print("sent", key)

producer.flush()
producer.close()
