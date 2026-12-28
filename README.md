
# CryptoStream

### Distributed Cryptocurrency Market Data Processing, Comparison and Real-Time Monitoring

## Public Dashboard Preview

**[Open CryptoStream Dashboard](https://cryptostream-dashboard.netlify.app)**

Explore the interactive CryptoStream dashboard directly in your browser.

The public Netlify preview includes:

- Five supported cryptocurrency assets.
- Recorded market prices from CryptoStream.
- 4,738 historical observations.
- Interactive cryptocurrency and data-source selection.
- Historical price charts.
- Exchange comparisons.
- Recent processing batch records.

The preview uses recorded application data and does not require a local Docker installation.

The complete live ingestion, RabbitMQ processing, PostgreSQL storage, Redis WebSocket streaming and operational monitoring system remains available through the local Docker deployment described in this README.

CryptoStream is a distributed Python-based cryptocurrency market data platform that collects, validates, processes, stores and visualizes market information from multiple data providers.

The system combines automated data ingestion, message-driven processing, parallel workers, persistent storage, real-time communication and operational monitoring within a containerized architecture.

## Project Objectives

- Automate cryptocurrency market data collection.
- Support both external APIs and historical CSV ingestion.
- Validate and process market records reliably.
- Compare cryptocurrency prices across compatible exchanges.
- Implement distributed processing using RabbitMQ and parallel workers.
- Store historical market information in PostgreSQL.
- Deliver live updates using Redis and WebSockets.
- Provide a browser-based cryptocurrency dashboard.
- Monitor system availability and performance.
- Demonstrate failure detection and graceful recovery.

## Key Features

### Data Ingestion

- Binance, Bybit and CoinPaprika integration.
- Five supported cryptocurrencies: BTC, ETH, SOL, BNB and XRP.
- Automated collection every 120 seconds.
- Historical CSV ingestion.
- Raw JSON batch staging.
- Persistent scheduler publication tracking.

### Distributed Processing

- RabbitMQ message-based communication.
- Four parallel Python processing workers.
- Manual message acknowledgments.
- Processing retries.
- Dead-letter queue handling.
- Duplicate batch prevention.
- Record validation and rejection tracking.

### Market Data and Comparison

- PostgreSQL-based persistent storage.
- Latest cryptocurrency market prices.
- Historical price records.
- Exchange price comparisons.
- Absolute and percentage price differences.
- Data freshness and timestamp validation.

Binance and Bybit quotations are compared where their trading pairs and quotation semantics are compatible. CoinPaprika provides aggregated market reference data and should not be interpreted as an equivalent executable exchange quote.

### Real-Time Streaming

- Redis Pub/Sub integration.
- FastAPI REST endpoints.
- WebSocket communication.
- Multiple simultaneous browser clients.
- Automatic dashboard updates.
- Best-effort event publication without compromising database processing.

### Monitoring and Observability

- Prometheus metrics collection.
- Pushgateway scheduler metric publication.
- Automatic discovery of worker metrics endpoints.
- RabbitMQ queue monitoring.
- Six Prometheus alert rules.
- Automatic Grafana data source provisioning.
- Fourteen-panel Grafana operational dashboard.

## System Architecture

```mermaid
flowchart TD
    A[Binance API] --> D[Ingestion Scheduler]
    B[Bybit API] --> D
    C[CoinPaprika API] --> D
    CSV[Historical CSV Files] --> D

    D --> RAW[Raw JSON Batch Storage]
    D --> MQ[RabbitMQ Processing Queue]

    MQ --> W1[Worker 1]
    MQ --> W2[Worker 2]
    MQ --> W3[Worker 3]
    MQ --> W4[Worker 4]

    RAW --> W1
    RAW --> W2
    RAW --> W3
    RAW --> W4

    W1 --> DB[(PostgreSQL)]
    W2 --> DB
    W3 --> DB
    W4 --> DB

    W1 --> REDIS[Redis Pub/Sub]
    W2 --> REDIS
    W3 --> REDIS
    W4 --> REDIS

    DB --> API[FastAPI REST API]
    REDIS --> WS[WebSocket Streaming]

    API --> NGINX[Nginx]
    WS --> NGINX
    NGINX --> UI[CryptoStream Dashboard]

    MQ --> DLQ[Failed Message Queue]
```

## Monitoring Architecture

```mermaid
flowchart LR
    S[Scheduler] -->|Push cycle metrics| PG[Pushgateway]
    P[Prometheus] -->|Scrape metrics| PG
    P -->|Scrape worker metrics| W[Four Workers]
    P -->|Scrape queue metrics| R[RabbitMQ]
    P -->|Evaluate rules| A[Prometheus Alerts]
    G[Grafana] -->|Query metrics| P
    G --> D[Operational Dashboard]
```

## Technology Stack

| Technology | Responsibility |
|---|---|
| Python | Application logic and data processing |
| FastAPI | REST API and WebSocket endpoints |
| PostgreSQL | Persistent database storage |
| Psycopg | PostgreSQL connectivity |
| RabbitMQ | Distributed message processing |
| Pika | Python RabbitMQ client |
| Redis | Real-time event publication and subscription |
| Prometheus | Metrics collection and alert evaluation |
| Pushgateway | Scheduler metrics collection |
| Grafana | Operational monitoring visualization |
| Nginx | Reverse proxy and static dashboard hosting |
| HTML, CSS, JavaScript | Browser-based user interface |
| Docker | Containerized execution |
| Docker Compose | Multi-service orchestration |
| Git and GitHub | Version control and collaboration |

## Project Structure

```text
CryptoStream/
├── api/
│   ├── main.py
│   ├── market_routes.py
│   ├── comparison_routes.py
│   ├── websocket_manager.py
│   └── websocket_routes.py
├── database/
│   ├── connection.py
│   ├── repository.py
│   ├── read_repository.py
│   └── schema.sql
├── ingestor/
│   ├── collector.py
│   ├── csv_collector.py
│   └── scheduler.py
├── messaging/
│   ├── connection.py
│   ├── consumer.py
│   ├── publisher.py
│   ├── retry.py
│   └── topology.py
├── monitoring/
│   ├── worker_metrics.py
│   ├── scheduler_metrics.py
│   ├── prometheus/
│   │   ├── prometheus.yml
│   │   └── alerts.yml
│   └── grafana/
│       ├── dashboards/
│       │   └── cryptostream-overview.json
│       └── provisioning/
│           ├── dashboards/
│           │   └── dashboard.yml
│           └── datasources/
│               └── prometheus.yml
├── staging/
│   ├── inbox/
│   └── raw/
├── streaming/
│   ├── connection.py
│   ├── publisher.py
│   └── subscriber.py
├── tests/
├── ui/
│   ├── index.html
│   ├── styles.css
│   ├── app.js
│   └── nginx.conf
├── worker/
│   ├── comparator.py
│   ├── processor.py
│   └── transformer.py
├── docs/
├── .env.example
├── .gitignore
├── .dockerignore
├── config.py
├── Dockerfile
├── docker-compose.yml
├── requirements.txt
├── requirements-dev.txt
└── README.md
```

## Installation and Setup

### Prerequisites

- Git.
- Docker and Docker Compose.
- Internet access for external cryptocurrency APIs and initial image downloads.
- Sufficient memory and disk space.
- Python 3.15 for local development and testing.

Docker Desktop with WSL 2 is recommended for Windows users.

A separate Linux installation is not required when Docker Desktop is configured to run Linux containers.

An 8 GB RAM development machine has been used successfully for the non-Grafana deployment, although memory pressure was considerable. A machine with 16 GB RAM is recommended for the complete development and monitoring environment.

### 1. Clone the Repository

```bash
git clone https://github.com/mttalha279/CryptoStream.git
cd CryptoStream
```

During development, check out the required feature branch if its changes have not yet been merged into main.

```bash
git fetch origin
git switch feature/monitoring-observability
```

For the final submitted version, use the main branch after the integration pull request has been merged.

### 2. Configure Environment Variables

On Windows PowerShell:

```powershell
Copy-Item .env.example .env
```

On Linux or macOS:

```bash
cp .env.example .env
```

If `.env` already exists, preserve its existing configuration instead of overwriting it.

Open `.env` and configure your own private passwords:

```dotenv
DB_PASSWORD=
RABBITMQ_PASSWORD=
GRAFANA_ADMIN_PASSWORD=
```

Provide non-empty values before running Docker Compose.

Do not publish or commit the actual `.env` file.

### 3. Validate the Configuration

```bash
docker compose config --quiet
docker compose config --services
```

### 4. Build the Application Image

```bash
docker compose build worker
```

The shared application image is used by the workers, scheduler and FastAPI service.

Verify the installed dependencies:

```bash
docker run --rm cryptostream-worker:local python -m pip check
```

### 5. Start the Complete Deployment

```bash
docker compose up -d --no-build
```

Docker will download missing infrastructure images as necessary.

Check the running services:

```bash
docker compose ps
```

The complete deployment is designed to contain 10 services and 13 containers, including four worker replicas.

### Alternative: Run Without Grafana

If Grafana is unavailable or system resources are limited, the core application and Prometheus monitoring can run independently:

```bash
docker compose up -d --no-build postgres rabbitmq redis prometheus pushgateway worker api nginx scheduler
```

This deployment contains 12 containers.

The Grafana password must still be configured because the Compose file references it.

No Grafana container or image download is required for the explicitly selected services.

### Enable RabbitMQ Prometheus Metrics

After RabbitMQ starts, ensure its Prometheus plugin is enabled:

`docker compose exec rabbitmq rabbitmq-plugins enable rabbitmq_prometheus`

This step applies to both deployment options. Allow Prometheus time to discover and scrape its targets.

## Service Access

All published service ports are bound to the local machine.

| Service | Address |
|---|---|
| CryptoStream Dashboard | http://localhost:8081 |
| FastAPI | http://localhost:8000 |
| Swagger API Documentation | http://localhost:8000/docs |
| RabbitMQ Management | http://localhost:15672 |
| Prometheus | http://localhost:9090 |
| Prometheus Targets | http://localhost:9090/targets |
| Prometheus Alerts | http://localhost:9090/alerts |
| Pushgateway | http://localhost:9091 |
| Grafana | http://localhost:3000 |

The dashboard port can be configured through `DASHBOARD_PORT`.

Grafana uses the username `admin` and the locally configured Grafana administrator password on initial deployment.

## API Reference

The following endpoints are available directly through FastAPI.

| Method | Endpoint | Description |
|---|---|---|
| GET | `/` | Application information |
| GET | `/health` | API health check |
| GET | `/health/db` | PostgreSQL health check |
| GET | `/health/streaming` | Redis subscriber and WebSocket status |
| GET | `/prices/latest` | Latest market prices |
| GET | `/prices/latest/{symbol}` | Latest prices for a cryptocurrency |
| GET | `/prices/history/{symbol}` | Historical cryptocurrency prices |
| GET | `/batches` | Recent processed batches |
| GET | `/comparisons` | Exchange comparisons for all supported symbols |
| GET | `/comparisons/{symbol}` | Exchange comparison for one symbol |
| WS | `/ws/live` | Real-time WebSocket events |

Supported symbols:

```text
BTC, ETH, SOL, BNB, XRP
```

Symbols are normalized to uppercase during API validation.

Historical price requests support a `limit` between 1 and 1000.

Recent batch requests support a `limit` between 1 and 100.

### Example Requests

```text
http://localhost:8000/prices/latest
http://localhost:8000/prices/latest/BTC
http://localhost:8000/prices/history/BTC?limit=100
http://localhost:8000/comparisons/ETH
http://localhost:8000/batches?limit=10
```

The dashboard accesses REST endpoints through the Nginx `/api/` reverse proxy.

## Processing Workflow

1. The scheduler collects cryptocurrency data from configured sources.
2. Collected records are saved as raw JSON batches.
3. Batch messages are published to RabbitMQ.
4. Available Python workers consume messages.
5. Records are validated and transformed.
6. Valid records are stored in PostgreSQL.
7. Invalid records are tracked as rejections.
8. Successfully processed messages are acknowledged.
9. Batch completion events are published through Redis.
10. FastAPI broadcasts updates to connected WebSocket clients.
11. The dashboard refreshes the market information.

Duplicate batches are detected to avoid repeated database processing.

Redis publication failures do not invalidate successful database processing.

## Database Design

CryptoStream uses PostgreSQL with three related tables.

```mermaid
erDiagram
    BATCHES ||--o{ CRYPTO_PRICES : contains
    BATCHES ||--o{ REJECTED_RECORDS : contains

    BATCHES {
        UUID batch_id PK
        VARCHAR batch_type
        VARCHAR status
        INTEGER total_records
        INTEGER valid_records
        INTEGER rejected_records
        INTEGER attempt_count
        TIMESTAMPTZ created_at
    }

    CRYPTO_PRICES {
        BIGINT id PK
        UUID batch_id FK
        VARCHAR source
        VARCHAR symbol
        VARCHAR currency
        NUMERIC price
        NUMERIC ask_price
        NUMERIC bid_price
        NUMERIC volume_24h_quote
        NUMERIC change_24h_pct
        TIMESTAMPTZ recorded_at
    }

    REJECTED_RECORDS {
        BIGINT id PK
        UUID batch_id FK
        INTEGER record_index
        VARCHAR source
        VARCHAR symbol
        TEXT reason
        TIMESTAMPTZ rejected_at
    }
```

| Table | Purpose |
|---|---|
| `batches` | Tracks ingestion batches, processing status and record counts |
| `crypto_prices` | Stores validated cryptocurrency market observations |
| `rejected_records` | Stores rejected records and validation failure reasons |

The schema uses primary keys, foreign keys, unique constraints, validation constraints and indexes.

Each cryptocurrency price observation is uniquely identified by its symbol, source, currency and recorded timestamp. Rejected records are uniquely identified by batch ID and record index.

The complete database definition is available in [`database/schema.sql`](database/schema.sql).

## CSV Ingestion

Historical CSV files are placed inside:

```text
staging/inbox/
```

CSV inputs must contain the following required columns:

```csv
symbol,price,currency,volume_24h_quote,change_24h_pct,timestamp
```

The collector uses SHA-256 content hashing and deterministic batch identifiers to detect previously imported file contents. Invalid market records are handled during subsequent validation and processing.

See `ingestor/csv_collector.py` for the implementation.

A reproducible demonstration dataset is available at [`docs/examples/synthetic-market-history.csv`](docs/examples/synthetic-market-history.csv).

It contains six synthetic observations designed to demonstrate:

- Historical observations with different timestamps.
- Different quote currencies for the same cryptocurrency.
- Exact duplicate observation rejection.
- Invalid negative price rejection.

Expected transformation results are four valid and two rejected records.

These values are synthetic, not actual market observations. Use an isolated verification database when testing this example to avoid contaminating normal market data.

The scheduler processes eligible CSV files and tracks previously imported batches to avoid unnecessary repeated imports.

Raw batch output is stored inside:

```text
staging/raw/
```

Runtime staging files and scheduler state should not be committed to Git.

## Monitoring Dashboard

The provisioned Grafana dashboard contains 14 panels:

1. Active Workers.
2. Pending Queue Messages.
3. Failed Queue Messages.
4. Seconds Since Last Scheduler Cycle.
5. Batch Processing Outcomes.
6. Records Processed.
7. Worker Processing Duration - P95.
8. Currently Processing Batches.
9. Worker Retries and Streaming Failures.
10. RabbitMQ Queue Activity.
11. Scheduler Collection and Publication.
12. Scheduler Pending Batches and Errors.
13. Scheduler Cycle Duration.
14. Monitoring Target Availability.

The dashboard is provisioned automatically from version-controlled configuration files.

Grafana connects to Prometheus through the internal Docker address:

```text
http://prometheus:9090
```

## Prometheus Alert Rules

| Alert | Condition | Severity |
|---|---|---|
| WorkerDown | Fewer than four available workers for one minute | Critical |
| QueueBacklog | More than ten waiting messages for two minutes | Warning |
| DeadLetterGrowing | Detected growth in failed message count over a ten-minute window, sustained for one minute | Warning |
| SchedulerStale | Missing scheduler timestamp or cycle age above five minutes, sustained for one minute | Critical |
| RabbitMQMetricsUnavailable | RabbitMQ scrape unavailable for one minute | Critical |
| PushgatewayUnavailable | Pushgateway scrape unavailable for one minute | Warning |

The rules are evaluated by Prometheus.

External notification delivery, such as email or messaging platform notifications, is not configured as part of this implementation.

## Local Development

Create a Python virtual environment.

Windows PowerShell:

```powershell
python -m venv .venv
.\.venv\Scripts\Activate.ps1
```

Linux or macOS:

```bash
python -m venv .venv
source .venv/bin/activate
```

Install dependencies:

```bash
python -m pip install -r requirements.txt
python -m pip install -r requirements-dev.txt
python -m pip check
```

Run the automated test suite:

```bash
python -m unittest discover -s tests -v
```

## Testing and Verification

The following results were demonstrated during development:

| Verification | Result |
|---|---|
| Automated test suite | 149/149 tests passed |
| Standard Dockerfile build | Passed |
| Non-Grafana deployment | 12 containers verified |
| Parallel processing workers | 4 of 4 verified |
| Prometheus scrape targets | 8 of 8 healthy |
| Prometheus alert configuration | 6 of 6 validated |
| Database health | Passed |
| Redis streaming health | Passed |
| Duplicate batch prevention | Passed |
| Multiple WebSocket clients | Passed |
| Redis failure and recovery | Passed |
| Worker failure and recovery | Passed |
| Pushgateway failure and recovery | Passed |
| Processing during monitoring outage | Passed |
| Grafana dashboard JSON syntax | Validated |
| Live Grafana rendering and queries | Verified by Noor; see [Grafana verification report](docs/grafana-verification.md) |
| Complete deployment including Grafana | 13 containers verified by Noor |
| Final non-Grafana integration | 10/10 verification stages passed |
| Historical CSV database integration | 6 inputs, 4 valid, 2 rejected |
| Historical CSV regression tests | 6/6 passed |
| Duplicate CSV file prevention | Passed |
| Database batch replay | No additional records inserted |
| Live API batch processing | 15/15 records valid and stored |
| WebSocket notification through Nginx | Passed using an actual live batch |
| Prometheus alert evaluation | 6/6 inactive and healthy |
| Scheduler metric freshness | Passed |
| Updated application images | All 6 Python containers verified |

Final integration verification checkpoint (December 28, 2026):

```text
d26900afbeb6eab1db9871d275119b1162123a40
```

The final automated test suite completed successfully with 149 tests.

The final Docker integration test used 12 containers without Grafana. Grafana was independently verified by Noor Fatima Bokhari on her deployment.

The synthetic CSV was processed using an isolated temporary PostgreSQL database. Replaying the same batch preserved one batch, four valid price records and two rejected records. The temporary database was removed after verification.

The CSV test exercised collection, transformation, database persistence and idempotency. The separate live API test exercised the normal RabbitMQ-driven pipeline and Redis WebSocket notification path.

### Resource Measurements

Observed during final non-Grafana integration verification:

| Measurement | Observed value |
|---|---:|
| Running containers | 12 |
| Combined container memory usage | Approximately 584.28 MiB |
| Four worker containers combined | Approximately 170.97 MiB |
| Docker images | 1.806 GB |
| Container writable storage | 180.2 KB |
| Local volumes | 75.68 MB |
| Build cache | 307.5 MB |

These measurements represent a point-in-time deployment snapshot. They exclude Docker Desktop, WSL, Windows, Grafana and other host-process memory overhead. They are not peak-load benchmarks.

See [Grafana verification report](docs/grafana-verification.md) for Noor's separately collected deployment evidence.

### Fault Tolerance Demonstration

A worker was intentionally stopped during operation.

Prometheus detected the reduction in available workers and triggered the WorkerDown alert.

After the worker was restored, all four workers became available and the alert cleared automatically.

Pushgateway was also intentionally stopped.

During the outage:

- Prometheus triggered the PushgatewayUnavailable alert.
- Core batch processing continued successfully.
- The scheduler reported a monitoring warning without stopping ingestion.

After restoration, fresh scheduler metrics were received and the alert cleared.

## Useful Docker Commands

View running containers:

```bash
docker compose ps
```

View scheduler logs:

```bash
docker compose logs --tail 50 scheduler
```

View worker logs:

```bash
docker compose logs --tail 50 worker
```

Inspect RabbitMQ queues:

```bash
docker compose exec rabbitmq rabbitmqctl list_queues name messages_ready messages_unacknowledged consumers
```

Check Redis connectivity:

```bash
docker compose exec redis redis-cli ping
```

Stop the application while preserving containers and volumes:

```bash
docker compose stop
```

Do not use `docker compose down -v` unless you intentionally want to delete persistent project volumes.

## Security Considerations

- Private credentials are stored in the local `.env` file.
- Credentials are excluded from the repository.
- Published service ports are bound to localhost.
- Worker metrics endpoints remain internal to the Docker network.
- Persistent PostgreSQL and RabbitMQ data are stored in named volumes.
- The current deployment is designed for local development and academic demonstration, not public internet exposure.

## Limitations

- External market data availability depends on third-party APIs and network connectivity.
- Market comparisons require compatible quote types, currencies and timestamps.
- CoinPaprika market prices are aggregated reference data.
- Redis Pub/Sub notifications may be missed during outages.
- Historical data availability depends on collected and imported records.
- Monitoring counter values reset when worker processes restart.
- Pushgateway reports scheduler snapshots rather than a durable event history.
- Resource-constrained machines may experience memory pressure.
- Docker images using moving tags may change over time.
- A controlled one-worker versus four-worker performance benchmark has not been established.
- The worker availability and recovery demonstration does not establish forced mid-batch termination and message redelivery under every failure scenario.
- Grafana runtime verification was performed independently by Noor and is documented in her verification report.

## Future Enhancements

- Additional cryptocurrency exchanges and supported trading pairs.
- Advanced historical data analysis.
- More comprehensive monitoring and regression tests.
- External alert notifications.
- Production-grade authentication and authorization.
- Cloud deployment and distributed infrastructure scaling.
- Extended data visualization and reporting.

## Development Team

| Name | Role |
|---|---|
| Muhammad Talha Tahir | Core development, distributed processing, API, deployment, monitoring implementation and verification |
| Noor Fatima Bokhari | Independent development setup, Grafana deployment and panel verification, Prometheus target validation, scheduler troubleshooting, resource measurements and technical verification report |

Contribution descriptions reflect the completed development and verification responsibilities of both team members.

## Conclusion

CryptoStream demonstrates the integration of automated cryptocurrency data collection, distributed message processing, persistent database storage, real-time communication and operational monitoring.

The project emphasizes modularity, reliability, scalability and fault tolerance within a reproducible containerized development environment.

Developed as a Python academic bonus project.
