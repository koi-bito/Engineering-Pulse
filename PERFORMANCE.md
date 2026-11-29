# Performance

> Methodology: [`backend/locustfile.py`](backend/locustfile.py) (`EngineeringPulseUser`, 5 concurrent users, 20s headless run) + FastAPI `/metrics` (`prometheus_client`). Local numbers reflect Docker Desktop on Windows and are **not** a substitute for AWS production measurements.

## Phase 1 — Local Docker Stack Baseline (2026-11-12)

Stack: local `docker-compose.yml` (`api`, `github-consumer`, `jira-consumer`, `dlq-consumer`, Kafka KRaft, PostgreSQL 16, Redis 7, LocalStack S3, Elasticsearch `8.13.4` with `ES_ENABLED=true`).

| Endpoint | Reqs | Failures | Median (ms) | Avg (ms) | Max (ms) | P99 (ms) | Throughput (req/s) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `POST /webhooks/github` | 10 | 0 | 56 | 68.16 | 117.29 | 120 | 0.53 |
| `GET /api/metrics/summary` | 32 | 0 | 3 | 4.52 | 42.18 | 42 | 1.68 |
| `GET /api/metrics/prs?range=7d` | 12 | 0 | 3 | 8.13 | 50.32 | 50 | 0.63 |
| `GET /api/metrics/cycle-time?range=30d` | 16 | 0 | 4 | 3.90 | 5.67 | 6 | 0.84 |
| `GET /api/sprint/active` | 4 | 0 | 5 | 5.10 | 7.34 | 7 | 0.21 |
| `GET /health` | 7 | 0 | 2 | 9.72 | 53.64 | 54 | 0.37 |
| **Aggregated** | **81** | **0** | **3** | **13.27** | **117.29** | **120** | **4.26** |

### Prometheus Snapshot After Run

- `kafka_consumer_lag` (`github-events` p0–p2, `jira-events` p0–p2, group `engineering-pulse-consumers`): `0.0` across all 6 partitions
- `cache_hit_ratio`: `0.631` (webhook writes invalidate cached metric keys immediately, forcing refresh on the next read)
- `postgres_pool_active_connections{service="api"}`: `1.0`

## Phase 3A — 90-Day High-Volume Dataset Load Test (2026-11-17)

Stack: local `docker-compose.yml` populated with 90-day realistic historical events (1,432 GitHub PRs/commits, 543 Jira issues/transitions; 1,975 total events). Locust executed with 20 concurrent users, ramp rate 5/s, 20s runtime with authenticated JWT token and signed webhooks.

| Endpoint | Reqs | Failures | Median (ms) | Avg (ms) | Max (ms) | P99 (ms) | Throughput (req/s) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: | ---: |
| `POST /webhooks/github` | 48 | 0 (0.0%) | 54 | 51.0 | 58 | 58 | 2.50 |
| `GET /api/metrics/summary` | 100 | 0 (0.0%) | 6 | 7.0 | 47 | 47 | 5.22 |
| `GET /api/metrics/prs?range=7d` | 41 | 0 (0.0%) | 7 | 9.0 | 41 | 41 | 2.14 |
| `GET /api/metrics/cycle-time?range=30d` | 43 | 0 (0.0%) | 7 | 9.0 | 52 | 52 | 2.24 |
| `GET /api/sprint/active` | 26 | 0 (0.0%) | 8 | 8.0 | 13 | 13 | 1.36 |
| `GET /health` | 27 | 0 (0.0%) | 3 | 4.0 | 35 | 35 | 1.41 |
| **Aggregated** | **285** | **0 (0.0%)** | **7** | **15.0** | **58** | **57** | **14.87** |

### Snapshot Metrics
- **Dataset**: 90 full days across 3 repositories (`acme/service-1..3`) and 2 Jira projects (`TEAM1`, `TEAM2`).
- **Elasticsearch Search**: 140 documents indexed and scored on test query `GET /api/search?q=auth`.
- **Consumer Lag**: `0.0` across all partitions after batch ingestion.
- **Error Rate**: `0.00%` across all endpoints under 20 concurrent simulated users.

## Phase 5 — Elasticsearch Relevance Tuning & Search Latency (2026-11-30)

Live evaluation of search relevance scoring against local Docker Elasticsearch `8.13.4` (`engineering-events` alias -> `engineering-events-v2`, 2,642 documents) using `scripts/evaluate_search_quality.py --es-url http://localhost:9200`:

| Metric | Before Tuning (v1 Standard Analyzer) | After Tuning (v2 Custom Analyzer + Boosting) | Target / SLA | Status |
| --- | ---: | ---: | ---: | --- |
| **Top-1 Match Accuracy (Precision@1)** | `[NOT MEASURED — run manually]` | **80.0% (8/10)** | $\ge 90\%$ | **Measured (2/10 missed on seeded corpus)** |
| **Mean Reciprocal Rank (MRR)** | `[NOT MEASURED — run manually]` | **0.800** | $\ge 0.90$ | **Measured** |
| **Mean NDCG@5** | `[NOT MEASURED — run manually]` | **0.800** | $\ge 0.90$ | **Measured** |
| **Average Query Latency** | `[NOT MEASURED — run manually]` | **17.84 ms** | $< 50\text{ ms}$ | **PASS** |
| **P99 Query Latency** | `[NOT MEASURED — run manually]` | **45.44 ms** | $< 100\text{ ms}$ | **PASS** |
| **Average Score Gain (`title^3`)** | `[NOT MEASURED — run manually]` | `[NOT MEASURED — run manually]` | $> +50\%$ | `[NOT MEASURED — run manually]` |

### Latency Overhead Analysis:
Live query latency across the 10-query suite averaged **17.84 ms** with **45.44 ms** P99 (including `word_delimiter_graph` tokenization and `fuzziness: "AUTO"` with `prefix_length: 2`), well within the `< 100ms P99` production SLA. Unboosted v1 baseline comparison was not emitted by `evaluate_search_quality.py --es-url`.

## JWT Middleware Latency (2026-11-30)

Measured sequentially across 100 warmed HTTP requests per endpoint against the running local Docker `api` container (`ENVIRONMENT=local`):

| Endpoint | Requests | Avg (ms) | P50 (ms) | P99 (ms) |
| --- | ---: | ---: | ---: | ---: |
| `GET /health` (unauthenticated baseline) | 100 | 1.78 | 1.70 | 2.74 |
| `GET /api/teams` (JWT-authenticated + Postgres lookup) | 100 | 5.09 | 5.08 | 6.19 |
| **Measured Overhead (Protected − Baseline)** | — | **+3.31 ms** | **+3.38 ms** | **+3.45 ms** |

## Phase 4 — Anomaly Detection Performance (2026-11-30)

Measured against `demo-org-1`'s team (`Demo Ops 1`) seeded with 8 historical baseline days (`avg_cycle_time=4.0h`, `prs_merged_count=1.0`) and live webhook ingestion through Kafka into PostgreSQL:

- **Event Receipt → PostgreSQL Write Latency (6 synthetic PR webhooks):** **88.55 ms** average, **120.51 ms** max.
- **Detection + Alert Write + WebSocket Fan-Out (`POST /api/alerts/run-cycle`):** **68.61 ms** end-to-end (`2` alerts persisted to `workflow_alerts` and delivered over `WS /ws/feed`: `avg_cycle_time` `critical` `69.43h` vs `4.0h` expected; `prs_merged_count` `warning` `7.0` vs `1.0` expected).
- **False-Positive Rate on Normal Event (4.0h PR within baseline):** **0.0%** (`0` alerts triggered out of `1` normal evaluation cycle).

## Phase 1 — AWS Production Eval (Pending Live Deploy)

To be measured once Terraform is applied to AWS and Phase 1 Eval runs against the deployed EC2/RDS/ALB/CloudFront stack:

- [ ] Webhook receiver P99 response time under normal load
- [ ] End-to-end latency (webhook received → event appears in dashboard)
- [ ] Kafka consumer lag at steady state (AWS EC2)
- [ ] Redis cache hit ratio on metric endpoints (AWS EC2)
- [ ] Consumer saturation threshold (`events/sec` before consumer lag grows)

