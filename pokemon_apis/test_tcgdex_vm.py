import requests
import pandas as pd

BASE_URL = "https://api.tcgdex.net/v2/en"

def get_single_card(card_id: str):
    url = f"{BASE_URL}/cards/{card_id}"
    print("Requesting:", url)
    resp = requests.get(url, timeout=15)
    print("Status code:", resp.status_code)
    resp.raise_for_status()
    return resp.json()

def list_cards(limit: int = 20):
    url = f"{BASE_URL}/cards"
    print("Requesting:", url)
    resp = requests.get(url, timeout=30)
    print("Status code:", resp.status_code)
    resp.raise_for_status()
    data = resp.json()
    return data[:limit]

if __name__ == "__main__":
    print("🔸 Testing single card...")
    card = get_single_card("swsh3-136")  # example card id
    print("Card name:", card.get("name"))
    print("Set:", card.get("set", {}).get("id"), "-", card.get("set", {}).get("name"))
    print("Has pricing:", bool(card.get("pricing")))

    print("\n🔸 Testing list of cards...")
    cards = list_cards(20)
    print("Got", len(cards), "cards")
    df = pd.json_normalize(cards)
    df.to_csv("tcgdex_cards_sample_vm.csv", index=False)
    print("Saved tcgdex_cards_sample_vm.csv")
