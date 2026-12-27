from pathlib import Path
import os
from dotenv import load_dotenv

# Project directories
BASE_DIR = Path(__file__).resolve().parent

# Load environment variables from .env file
load_dotenv(BASE_DIR / ".env")

STAGING_DIR = BASE_DIR / "staging"
RAW_DIR = STAGING_DIR / "raw"
INBOX_DIR = STAGING_DIR / "inbox"

# Cryptocurrencies
COINS = ["BTC", "ETH", "SOL", "BNB", "XRP"]

# CoinPaprika identifiers
COINPAPRIKA_IDS = {
    "BTC": "btc-bitcoin",
    "ETH": "eth-ethereum",
    "SOL": "sol-solana",
    "BNB": "bnb-binance-coin",
    "XRP": "xrp-xrp"
}

# API configuration
BINANCE_BASE_URL = "https://data-api.binance.vision"
BYBIT_BASE_URL = "https://api.bybit.com"
COINPAPRIKA_BASE_URL = "https://api.coinpaprika.com/v1"

# Pipeline configuration
REQUEST_TIMEOUT = 20
INGESTION_INTERVAL = 120

# Retry configuration
MAX_RETRIES = 3
RETRY_BASE_DELAY = 1
MAX_RETRY_DELAY = 30

# Data freshness configuration
MAX_QUOTE_AGE = 180
MAX_TIME_DIFFERENCE = 30
MAX_FUTURE_SKEW = 5

# Estimated currency conversion
PKR_RATE = 278.50

# PostgreSQL database configuration
DB_HOST = os.getenv("DB_HOST", "localhost")
DB_PORT = int(os.getenv("DB_PORT", "5432"))
DB_NAME = os.getenv("DB_NAME", "cryptostream")
DB_USER = os.getenv("DB_USER", "cryptostream")
DB_PASSWORD = os.getenv("DB_PASSWORD", "")
DB_CONNECT_TIMEOUT = 10
# RabbitMQ configuration
RABBITMQ_HOST = os.getenv("RABBITMQ_HOST", "localhost")
RABBITMQ_PORT = int(os.getenv("RABBITMQ_PORT", "5672"))
RABBITMQ_USER = os.getenv("RABBITMQ_USER", "cryptostream")
RABBITMQ_PASSWORD = os.getenv("RABBITMQ_PASSWORD", "")
RABBITMQ_VHOST = os.getenv("RABBITMQ_VHOST", "/")

RABBITMQ_HEARTBEAT = 60
RABBITMQ_SOCKET_TIMEOUT = 10
RABBITMQ_STACK_TIMEOUT = 15
RABBITMQ_BLOCKED_TIMEOUT = 30
# Redis configuration
REDIS_HOST = os.getenv("REDIS_HOST", "localhost")
REDIS_PORT = int(os.getenv("REDIS_PORT", "6379"))
REDIS_DB = int(os.getenv("REDIS_DB", "0"))

REDIS_CHANNEL = os.getenv(
    "REDIS_CHANNEL",
    "crypto.updates"
)

REDIS_CONNECT_TIMEOUT = 5
REDIS_SOCKET_TIMEOUT = 5
# Monitoring configuration
WORKER_METRICS_ENABLED = os.getenv(
    "WORKER_METRICS_ENABLED",
    "false"
).lower() == "true"

WORKER_METRICS_PORT = int(
    os.getenv("WORKER_METRICS_PORT", "9100")
)

PUSHGATEWAY_URL = os.getenv(
    "PUSHGATEWAY_URL",
    "http://localhost:9091"
)

SCHEDULER_METRICS_ENABLED = os.getenv(
    "SCHEDULER_METRICS_ENABLED",
    "false"
).lower() == "true"

PUSHGATEWAY_TIMEOUT = 5