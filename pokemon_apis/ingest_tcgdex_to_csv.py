import os
from pathlib import Path

from tcgdex_client import list_cards, list_sets


BASE_OUTPUT_DIR = Path(os.path.expanduser("~/pokemon_data"))


def ingest_language(lang: str = "en", card_limit: int = 500):
    """
    Ingest cards + sets for a given language and save them as CSVs
    under ~/pokemon_data.
    """
    BASE_OUTPUT_DIR.mkdir(parents=True, exist_ok=True)

    print(f"🔸 Ingesting TCGdex data for lang={lang} (limit={card_limit})")

    # 1) Cards
    print("  -> Fetching cards...")
    df_cards = list_cards(lang=lang, limit=card_limit)
    cards_path = BASE_OUTPUT_DIR / f"tcgdex_cards_{lang}.csv"
    df_cards.to_csv(cards_path, index=False)
    print("  -> Saved cards to:", cards_path)

    # 2) Sets
    print("  -> Fetching sets...")
    df_sets = list_sets(lang=lang)
    sets_path = BASE_OUTPUT_DIR / f"tcgdex_sets_{lang}.csv"
    df_sets.to_csv(sets_path, index=False)
    print("  -> Saved sets to:", sets_path)

    print("✅ Done.")


if __name__ == "__main__":
    # You can call this for multiple languages if you want (en, fr, ...)
    ingest_language(lang="en", card_limit=500)
    # Example: also ingest French later
    # ingest_language(lang="fr", card_limit=500)
