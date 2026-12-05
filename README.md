# 1 TB/Day Webhook Ingestion System — Rover Technical Screening

**Assignment:** *"1 TB/Day Webhook: Receive 1 TB/day of webhook events, deduplicate retries (idempotency), and store reliably in S3."*  
**Role:** Rover — Full-Stack Software Engineer  
**Status:** Proposed System Design (Not implemented or deployed)

---

## Objective

Design a practical, fault-tolerant webhook ingestion pipeline capable of:
- Ingesting **1 TB/day** (~11.57 MB/s average; ~1,157 events/sec average and ~5,787 events/sec at 5x peak under assumed 10 KB average payloads).
- Deduplicating retried and concurrent webhook events atomically.
- Avoiding API-to-queue dual-write data loss.
- Archiving all accepted payloads reliably in **Amazon S3**.

---

## Architecture Overview

```text
Webhook Producer -> AWS ALB -> Node.js/Express API -> PostgreSQL (Idempotency + Events + Transactional Outbox)
                                                         |
                                                  Outbox Dispatcher -> Amazon SQS Standard (+ DLQ) -> Node.js Workers -> Amazon S3
```

### Technology Stack
- **Ingestion API, Outbox Dispatcher & Workers:** Node.js + Express.js (Dockerized for ECS/Fargate)
- **Database & Transactional Outbox:** Amazon RDS PostgreSQL (`webhook_idempotency`, daily-partitioned `webhook_events`, `webhook_outbox`)
- **Message Queue:** Amazon SQS Standard + Dead Letter Queue (with S3 Claim-Check for payloads > 200 KB)
- **Object Storage:** Amazon S3 (gzip-compressed, Hive-partitioned, deterministic keys, lifecycle tiering)

*Delivery guarantee: At-least-once delivery with idempotent processing (achieving reliable, effectively-once processing).*

---

## Repository Contents

- **[system-design.md](./system-design.md)** — Complete 28-section System Design document including capacity calculations, 4 Mermaid diagrams, API contract, PostgreSQL schema, Transactional Outbox flow, S3 storage design, failure recovery, and cost analysis.
