import json
import random
import sys
import urllib.parse
import urllib.request

ITEMS = [
    "laptop",
    "phone",
    "headphones",
    "keyboard",
    "monitor",
    "mouse",
    "webcam",
    "charger",
    "tablet",
    "speaker",
]

BASE_URL = "http://localhost:8000"


def main() -> None:
    item = random.choice(ITEMS)
    quantity = random.randint(1, 5)
    params = urllib.parse.urlencode({"item": item, "quantity": quantity})
    url = f"{BASE_URL}/order?{params}"
    req = urllib.request.Request(url, method="POST")
    try:
        with urllib.request.urlopen(req) as resp:
            data = json.loads(resp.read())
        print(f"placed: {item} x{quantity}  →  {data['order_id']}")
    except Exception as e:
        print(f"error: {e}", file=sys.stderr)
        sys.exit(1)
