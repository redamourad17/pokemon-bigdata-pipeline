import json
import os
import time
from datetime import datetime, timezone

import requests
from kafka import KafkaProducer

KAFKA_BOOTSTRAP = "localhost:9092"
TOPIC = "pokemon_raw_cards"

# We will fetch 1 card per page, and increment the page each run.
PAGE_SIZE = 1
STATE_FILE = os.path.join(os.path.dirname(__file__), ".page_state.txt")

def read_page() -> int:
    try:
        with open(STATE_FILE, "r", encoding="utf-8") as f:
            return max(1, int(f.read().strip()))
    except Exception:
        return 1

def write_page(page: int) -> None:
    with open(STATE_FILE, "w", encoding="utf-8") as f:
        f.write(str(page))

def get_with_retry(url: str, max_tries: int = 5, timeout_s: int = 60):
    last_err = None
    for attempt in range(1, max_tries + 1):
        try:
            r = requests.get(url, timeout=timeout_s)
            r.raise_for_status()
            return r
        except Exception as e:
            last_err = e
            if attempt == max_tries:
                return None
            sleep_s = 2 ** attempt
            print(f"API error (attempt {attempt}/{max_tries}): {e} -> sleeping {sleep_s}s")
            time.sleep(sleep_s)
    return None

def main():
    page = read_page()

    # pokemontcg.io v2 supports page & pageSize
    url = f"https://api.pokemontcg.io/v2/cards?page={page}&pageSize={PAGE_SIZE}"

    resp = get_with_retry(url)
    if resp is None:
        print("API failed after retries. Skipping this run (no crash).")
        return

    payload = resp.json()
    data = payload.get("data", [])

    # If we hit beyond the last page, reset to 1
    if not data:
        print("No data returned (end reached). Resetting page to 1.")
        write_page(1)
        return

    card = data[0]
    card_id = card.get("id", f"page-{page}")

    event = {
        "event_time_utc": datetime.now(timezone.utc).isoformat(),
        "source": "pokemontcg.io",
        "card_id": card_id,
        "card": card,
    }

    producer = KafkaProducer(
        bootstrap_servers=KAFKA_BOOTSTRAP,
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        acks="all",
        retries=3,
        linger_ms=10,
    )

    producer.send(TOPIC, event)
    producer.flush()
    producer.close()

    print(f"sent {card_id} (page={page})")

    # Move to next page for the next run
    write_page(page + 1)

if __name__ == "__main__":
    main()
