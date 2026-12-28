# CryptoStream — Grafana Monitoring Verification Report

**Verification date:** 28 December 2026
**Project:** CryptoStream
**Repository:** https://github.com/mttalha279/CryptoStream
**Dashboard:** CryptoStream - Operational Monitoring
**Dashboard UID:** `cryptostream-overview`

## 1. Purpose

This report documents independent verification of the CryptoStream monitoring dashboard. It records the Prometheus query tests, Grafana panel inspection, scheduler troubleshooting, resource observations, and limitations.

The report documents verification work, not authorship of the monitoring implementation.

## 2. Deployment Overview

The Docker Compose deployment contained 13 running containers.

| Component | State |
|---|---|
| API | Healthy |
| Nginx | Healthy |
| PostgreSQL | Healthy |
| RabbitMQ | Healthy |
| Redis | Healthy |
| Grafana | Running |
| Prometheus | Running |
| Pushgateway | Running |
| Scheduler | Running |
| Workers | 4 running |

Grafana: `http://localhost:3000`
Prometheus: `http://localhost:9090`
Pushgateway: `http://localhost:9091`

Grafana health endpoint returned database status `ok`, version `13.4.1`.

Prometheus data source UID: `cryptostream-prometheus`.

## 3. Verification Method

Two verification approaches were used:

1. Direct Prometheus API queries for dashboard expressions.
2. Visual inspection of Grafana dashboard screenshots.

A total of 19 PromQL expressions across 14 dashboard panels were tested. Successful queries returning zero were treated as valid results.

## 4. Prometheus Query Results

All 19 expressions returned successful responses.

| Panel | Metric | Result | Status |
|---|---|---:|---|
| 1 | Active Workers | 4 | PASS |
| 2 | Pending Queue Messages | 0 | PASS |
| 3 | Failed Queue Messages | 0 | PASS |
| 4 | Seconds Since Last Scheduler Cycle | 29.79 seconds | PASS |
| 5 | Batch Processing Outcomes | 3 status series | PASS |
| 6 | Records Processed | 3 status series | PASS |
| 7 | Worker Processing Duration P95 | 0.2425 seconds | PASS |
| 8 | Currently Processing Batches | 0 | PASS |
| 9 | Worker Retries | 0 | PASS |
| 9 | Streaming Failures | 0 | PASS |
| 10 | RabbitMQ Ready Messages | 0 | PASS |
| 10 | RabbitMQ Unacknowledged Messages | 0 | PASS |
| 10 | RabbitMQ Consumers | 4 | PASS |
| 11 | Scheduler API Batches | 1 | PASS |
| 11 | Scheduler CSV Batches | 0 | PASS |
| 11 | Scheduler Published Batches | 1 | PASS |
| 12 | Scheduler Pending Batches | 0 | PASS |
| 12 | Scheduler Cycle Errors | 0 | PASS |
| 13 | Scheduler Cycle Duration | 3.58 seconds | PASS |
| 14 | Monitoring Target Availability | 8 series | PASS |

The five-minute batch outcome query returned approximately 3.16 successful, zero failed, and zero duplicate increases.

The records query returned approximately 47.37 valid, zero rejected, and 47.37 inserted increases. These are Prometheus `increase()` estimates, not exact integer transaction counts.

The `up` query returned eight target series, all reporting `1`.

## 5. Grafana Visual Verification

All 14 dashboard panels were visually inspected across two screenshots.

| Panel | Dashboard panel | Result |
|---|---|---|
| 1 | Active Workers | PASS |
| 2 | Pending Queue Messages | PASS |
| 3 | Failed Queue Messages | PASS |
| 4 | Seconds Since Last Scheduler Cycle | PASS |
| 5 | Batch Processing Outcomes | PASS |
| 6 | Records Processed | PASS |
| 7 | Worker Processing Duration P95 | PASS |
| 8 | Currently Processing Batches | PASS |
| 9 | Worker Retries and Streaming Failures | PASS |
| 10 | RabbitMQ Queue Activity | PASS |
| 11 | Scheduler Collection and Publication | PASS |
| 12 | Scheduler Pending Batches and Errors | PASS |
| 13 | Scheduler Cycle Duration | PASS |
| 14 | Monitoring Target Availability | PASS |

Observed dashboard state:
- Four active workers.
- Four RabbitMQ consumers.
- Zero ready processing and failed queue messages.
- Approximately 240 ms worker processing P95.
- Zero active batches in the captured observation.
- Zero retries and streaming failures.
- Scheduler collection and publication metrics visible.
- Zero scheduler pending batches and cycle errors.
- All eight monitoring targets available.

### Scheduler age comparison

The direct Prometheus query returned approximately 29.79 seconds, while the screenshot displayed approximately two minutes. These observations were captured at different times. The elapsed-time metric changes continuously, so this is recorded as a timing difference rather than a query failure.

## 6. Scheduler Metrics Troubleshooting

Scheduler metrics were initially unavailable because the existing scheduler container used an outdated image that lacked the required monitoring module.

The local `cryptostream-worker:local` image was checked, and the monitoring module import succeeded.

The scheduler was recreated using:

`docker compose up -d --no-deps --force-recreate scheduler`

After recreation:
- The monitoring module imported successfully.
- Scheduler logs showed successful metric publication to Pushgateway.
- `cryptostream_scheduler_last_cycle_timestamp_seconds` became available.
- Scheduler cycles completed successfully.
- Scheduler cycle errors remained zero.

This resolved the scheduler metrics publication issue without restarting the entire deployment.

## 7. Alert Rules

Six Prometheus alert rules were present and inactive during inspection. This records their observed state; it does not establish that every alert condition was independently triggered and tested.

## 8. Container Resource Utilization

Values collected using `docker stats --no-stream`:

| Container | Memory |
|---|---:|
| Scheduler | 34.64 MiB |
| Worker 1 | 43.90 MiB |
| Worker 2 | 43.04 MiB |
| Worker 3 | 42.84 MiB |
| Worker 4 | 44.53 MiB |
| Grafana | 254.90 MiB |
| Prometheus | 72.75 MiB |
| Pushgateway | 19.75 MiB |
| Nginx | 14.61 MiB |
| API | 62.12 MiB |
| PostgreSQL | 60.70 MiB |
| RabbitMQ | 146.00 MiB |
| Redis | 4.805 MiB |

Approximate combined memory usage: **839.59 MiB**.

This is a point-in-time snapshot, not a long-term benchmark.

### Docker storage

| Resource | Observed value |
|---|---:|
| Images | 3.75 GB |
| Containers | 188.4 kB |
| Local volumes | 141.6 MB |
| Build cache | 167.9 MB |

Approximately 61.32 MB of build cache was reclaimable.

## 9. Failure and Recovery Test Attribution

Worker outage/recovery and Pushgateway failure/recovery tests were reported as performed by Muhammad Talha Tahir.

These tests were not independently performed by Noor Fatima Bukhari during this verification activity. Their results are therefore not presented as independently reproduced tests in this report.

## 10. Limitations

- Prometheus query execution does not validate every possible failure scenario.
- Zero-valued metrics indicate observed values, not missing monitoring.
- Dashboard screenshots represent a particular observation window.
- Resource measurements are point-in-time snapshots.
- Alert triggering was not independently demonstrated.
- Worker and Pushgateway failure/recovery tests were not independently reproduced by the report author.

## 11. Overall Verification Verdict

**Prometheus query verification:** PASS — 19 of 19 expressions returned successfully.

**Grafana visual verification:** PASS — all 14 panels were inspected and rendered.

**Monitoring target availability:** PASS — all eight returned targets reported `up = 1`.

**Scheduler metrics publication:** PASS — metrics were successfully published after scheduler container recreation.

**Resource inspection:** COMPLETED.

The observed deployment demonstrated functioning dashboard rendering, Prometheus query execution, worker visibility, RabbitMQ monitoring, and scheduler metrics publication.

The verdict is limited to the environment and observation period documented in this report.

## 12. Contribution Summary

Noor Fatima Bukhari performed the following verification activities:

- Executed Prometheus API queries for all 19 dashboard expressions.
- Compared Prometheus results with all 14 Grafana panels.
- Inspected monitoring target availability.
- Verified scheduler metrics publication after troubleshooting the scheduler image.
- Collected Docker resource and storage information.
- Documented observations, limitations, and test ownership.

The monitoring implementation and previously performed failure/recovery tests are attributed to Muhammad Talha Tahir and the existing project contributors.

---

**End of Report**
