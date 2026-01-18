import os
import requests
from dotenv import load_dotenv

print("🔸 Script started")

# 1) Load .env
load_dotenv()
api_key = os.getenv("POKEMONTCG_API_KEY")
print("🔸 Loaded API key:", "FOUND" if api_key else "MISSING")

if not api_key:
    raise RuntimeError("POKEMONTCG_API_KEY is not set in .env")

base_url = "https://api.pokemontcg.io/v2"
headers = {"X-Api-Key": api_key}

print("🔸 Sending request...")

try:
    resp = requests.get(
        f"{base_url}/cards",
        headers=headers,
        params={"pageSize": 1},
        timeout=15
    )
    print("🔸 Got response, status code:", resp.status_code)
    print("🔸 Final URL:", resp.url)
    print("🔸 First 300 chars of body:")
    print(resp.text[:300])
    resp.raise_for_status()
except Exception as e:
    print("❌ Exception occurred:", repr(e))
