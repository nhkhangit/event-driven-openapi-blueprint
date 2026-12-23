# Event-Driven OpenAPI Blueprint (Java 17 + Kafka)

[![Java OpenAPI CI](https://github.com/nhkhangit/event-driven-openapi-blueprint/actions/workflows/java-ci.yml/badge.svg)](https://github.com/nhkhangit/event-driven-openapi-blueprint/actions/workflows/java-ci.yml)

A zero-secret **Java 17** reference architecture for **Enterprise Partner OpenAPI Integrations**: idempotent request handling, transactional outbox publishing to Apache Kafka, and HMAC-SHA256 webhook delivery with capped exponential backoff.

---

## Event-Driven Outbox & Partner Sandbox Flow

```mermaid
sequenceDiagram
    participant P as Partner Client
    participant API as Java OpenAPI Gateway
    participant DB as PostgreSQL + Outbox
    participant K as Apache Kafka
    participant WH as Webhook Dispatcher

    P->>API: POST /api/v1/transfers (Idempotency-Key)
    API->>DB: Verify Key Hash + Persist Tx & Outbox Record (Atomic)
    API-->>P: 202 Accepted (Replay Cached Receipt on Retry)
    DB->>K: OutboxPublisher -> Kafka Event Envelope
    K->>WH: Settlement Event
    WH->>P: Signed HMAC-SHA256 Webhook + Exponential Backoff
```

## Core Patterns Implemented

- **Idempotency Store (`IdempotencyStore.java`):** Thread-safe deduplication using `Idempotency-Key` + SHA-256 request body hash (`409` conflict on mismatched replay).
- **Transactional Outbox (`OutboxPublisher.java`):** Guarantees atomic persistence + Kafka publishing with bounded retry tracking.
- **Webhook Security (`WebhookSigner.java`):** Constant-time HMAC-SHA256 payload signing & capped exponential backoff.
- **API & Event Contracts:** [`openapi/partner-payments-v1.yaml`](./openapi/partner-payments-v1.yaml) and [`kafka/events-schema.json`](./kafka/events-schema.json).

**Try the receiving side.** A delivery notification times out and arrives three times. Which identifier keeps the customer from earning points twice? [Work through the webhook retries and outbox exercise in Vietnamese](https://geometal.store/system-design/webhook).

## Build & Verify

```bash
mvn -B test
```
