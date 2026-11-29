# Fault-Tolerant Webhook & Event Delivery Engine

Multi-tenant platform that accepts events over REST, buffers them in Kafka, and delivers them to each tenant's webhook URL with HMAC-SHA256 signatures, exponential-backoff retries, a dead-letter queue, and one-click replay.

> Status: **project scaffold (Week 0)**. Feature work follows the 6-week plan in `docs/`.

## Stack
Java 21 (Virtual Threads) · Spring Boot 3.3 · PostgreSQL 16 · Redis 7 (Lua rate limiter) · Apache Kafka (KRaft) · Prometheus · Grafana · k6 · Testcontainers · GitHub Actions

## Quick start
```bash
docker compose up -d
mvn spring-boot:run
curl localhost:8080/api/v1/ping
```
Full instructions: [SETUP.md](SETUP.md)

## Layout
```
src/main/java/com/yourname/webhook/   application code (packages added per feature)
src/main/resources/db/migration/      Flyway migrations (never edit an applied one)
src/main/resources/scripts/           Redis Lua scripts
infra/                                Prometheus + Grafana provisioning
load-test/k6/                         k6 load test scripts
scripts/verify.sh                     environment smoke check
docs/                                 design decisions, architecture notes
```

## Design decisions
Keep notes in `docs/decisions.md` as you go. They become the README's trade-offs section.
