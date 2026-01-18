import requests
import pandas as pd
from typing import List, Dict, Any

BASE_URL = "https://api.tcgdex.net/v2"


def get_card(card_id: str, lang: str = "en") -> Dict[str, Any]:
    """
    Fetch a single card with full details, including pricing when available.
    Example id: 'swsh3-136'
    """
    url = f"{BASE_URL}/{lang}/cards/{card_id}"
    resp = requests.get(url, timeout=15)
    resp.raise_for_status()
    return resp.json()


def list_cards(lang: str = "en", limit: int = 200) -> pd.DataFrame:
    """
    Fetch 'limit' card briefs (id, name, image, etc.) for the given language.
    """
    url = f"{BASE_URL}/{lang}/cards"
    resp = requests.get(url, timeout=30)
    resp.raise_for_status()
    data = resp.json()        # list of dicts
    data = data[:limit]       # slice to avoid huge downloads
    df = pd.json_normalize(data)
    return df


def list_sets(lang: str = "en") -> pd.DataFrame:
    """
    Fetch all sets metadata for the given language.
    """
    url = f"{BASE_URL}/{lang}/sets"
    resp = requests.get(url, timeout=30)
    resp.raise_for_status()
    data = resp.json()        # list of dicts
    df = pd.json_normalize(data)
    return df
