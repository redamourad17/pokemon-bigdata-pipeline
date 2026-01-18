import os
import time
from pathlib import Path
from typing import List, Dict, Any

import requests
import pandas as pd

BASE_URL = "https://api.tcgdex.net/v2"


def fetch_card_briefs(lang: str = "en", limit: int = 200) -> List[Dict[str, Any]]:
    """
    Fetch brief card objects (id, localId, name, image, ...)
    and return the first `limit` entries.
    """
    url = f"{BASE_URL}/{lang}/cards"
    resp = requests.get(url, timeout=30)
    resp.raise_for_status()
    data = resp.json()
    return data[:limit]


def fetch_full_cards(lang: str = "en", limit: int = 200) -> pd.DataFrame:
    """
    For the first `limit` card briefs, call /cards/{id} to get
    full details (rarity, set.*, types, pricing, etc.).
    """
    briefs = fetch_card_briefs(lang=lang, limit=limit)
    full_cards: List[Dict[str, Any]] = []

    print(f"🔸 Fetching full details for {len(briefs)} cards (lang={lang})")

    for i, brief in enumerate(briefs, start=1):
        card_id = brief.get("id")
        if not card_id:
            continue

        url = f"{BASE_URL}/{lang}/cards/{card_id}"
        try:
            resp = requests.get(url, timeout=15)
            resp.raise_for_status()
            full_cards.append(resp.json())
        except Exception as e:
            print(f"  ⚠️  Failed to fetch card {card_id}: {e}")
            continue

        if i % 50 == 0:
            print(f"  -> fetched {i} cards...")
        time.sleep(0.2)  # be nice to the API

    df = pd.json_normalize(full_cards)
    return df


if __name__ == "__main__":
    output_dir = Path(os.path.expanduser("~/pokemon_data"))
    output_dir.mkdir(parents=True, exist_ok=True)

    lang = "en"
    limit = 300  # adjust as you like

    df_full = fetch_full_cards(lang=lang, limit=limit)
    output_path = output_dir / f"tcgdex_cards_full_{lang}.csv"
    df_full.to_csv(output_path, index=False)

    print(f"✅ Saved full cards to: {output_path}")
    print(f"Rows: {len(df_full)}, Columns: {len(df_full.columns)}")
