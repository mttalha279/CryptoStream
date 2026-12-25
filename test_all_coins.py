
import urllib.request
import json
import math
from datetime import datetime, timezone

COINS = ["BTC", "ETH", "SOL", "BNB", "XRP"]


def fetch_json(url):
    request = urllib.request.Request(
        url,
        headers={"User-Agent": "CryptoStream/1.0"}
    )

    with urllib.request.urlopen(request, timeout=15) as response:
        return json.loads(response.read().decode("utf-8"))


def valid_price(value):
    price = float(value)

    if not math.isfinite(price) or price <= 0:
        raise ValueError("Invalid price")

    return price


def fetch_binance(symbol):
    url = (
        "https://data-api.binance.vision"
        "/api/v3/ticker/bookTicker"
        f"?symbol={symbol}USDT"
    )

    data = fetch_json(url)

    return valid_price(data["askPrice"])


def fetch_bybit(symbol):
    url = (
        "https://api.bybit.com/v5/market/tickers"
        f"?category=spot&symbol={symbol}USDT"
    )

    data = fetch_json(url)

    if data["retCode"] != 0:
        raise ValueError(data["retMsg"])

    records = data["result"]["list"]

    if not records:
        raise ValueError("Trading pair unavailable")

    return valid_price(records[0]["ask1Price"])


exchanges = {
    "Binance": fetch_binance,
    "Bybit": fetch_bybit
}

print("=" * 70)
print("CRYPTOSTREAM - MULTI-EXCHANGE PRICE COMPARISON")
print("=" * 70)

for coin in COINS:

    prices = {}

    print(f"\nCOIN: {coin}/USDT")
    print("-" * 50)

    for exchange, fetch_price in exchanges.items():

        try:
            price = fetch_price(coin)

            prices[exchange] = price

            timestamp = datetime.now(timezone.utc)

            print(f"{exchange}: {price:,.6f} USDT")
            print(f"Fetched at: {timestamp.isoformat()}")

        except Exception as error:
            print(f"[FAILED] {exchange}: {error}")

    if len(prices) >= 2:

        cheapest = min(prices, key=prices.get)
        highest = max(prices, key=prices.get)

        difference = prices[highest] - prices[cheapest]

        percentage = (
            difference / prices[cheapest]
        ) * 100

        print(f"Lowest ask exchange: {cheapest}")
        print(f"Price difference: {difference:,.6f} USDT")
        print(f"Percentage difference: {percentage:.4f}%")

    else:
        print("Insufficient data for comparison.")

print("\n" + "=" * 70)
print("TEST COMPLETED")
print("=" * 70)
