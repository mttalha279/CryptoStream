
import urllib.request
import json

apis = {
    "Binance": (
        "https://data-api.binance.vision/api/v3/ticker/price"
        "?symbol=BTCUSDT"
    ),
    "OKX": (
        "https://www.okx.com/api/v5/market/ticker"
        "?instId=BTC-USDT"
    ),
    "Bybit": (
        "https://api.bybit.com/v5/market/tickers"
        "?category=spot&symbol=BTCUSDT"
    ),
    "CoinPaprika": (
        "https://api.coinpaprika.com/v1/tickers/btc-bitcoin"
    )
}

print("=" * 55)
print("CRYPTOSTREAM - API CONNECTIVITY TEST")
print("=" * 55)

prices = {}

for name, url in apis.items():
    try:
        request = urllib.request.Request(
            url,
            headers={"User-Agent": "CryptoStream/1.0"}
        )

        with urllib.request.urlopen(request, timeout=15) as response:
            data = json.loads(response.read().decode("utf-8"))

        if name == "Binance":
            price = float(data["price"])

        elif name == "OKX":
            price = float(data["data"][0]["last"])

        elif name == "Bybit":
            price = float(data["result"]["list"][0]["lastPrice"])

        else:
            price = float(data["quotes"]["USD"]["price"])

        if name != "CoinPaprika":
            prices[name] = price

        currency = "USD" if name == "CoinPaprika" else "USDT"

        print(f"[SUCCESS] {name}: {price:,.2f} {currency}")

    except Exception as error:
        print(f"[FAILED] {name}: {error}")

print("=" * 55)

if len(prices) >= 2:
    cheapest = min(prices, key=prices.get)
    highest = max(prices, key=prices.get)
    difference = prices[highest] - prices[cheapest]

    print("BTC/USDT EXCHANGE COMPARISON")
    print(f"Lowest price exchange: {cheapest}")
    print(f"Lowest price: {prices[cheapest]:,.2f} USDT")
    print(f"Highest price exchange: {highest}")
    print(f"Price difference: {difference:,.2f} USDT")

else:
    print("Insufficient exchange data for comparison.")

print("=" * 55)
