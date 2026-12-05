# Scalable Webhook Ingestion System — System Design

**Target Role:** Rover — Full-Stack Software Engineer (Technical Screening Assignment)  
**Assignment:** *"1 TB/Day Webhook: Receive 1 TB/day of webhook events, deduplicate retries (idempotency), and store reliably in S3."*  
**Document Status:** Proposed Architecture (Design Document — Not Implemented or Deployed)

---

## 1. Executive Summary

This document presents the architecture for a scalable, fault-tolerant **Webhook Ingestion System** designed to ingest approximately **1 TB of webhook data per day** (~1,157 events/sec average, ~5,787 events/sec at 5x peak under assumed 10 KB average payloads), deduplicate retried and concurrent events, and reliably archive all accepted payloads to **Amazon S3**.

The design prioritizes **operational simplicity, durability, and correctness** over unnecessary distributed complexity:

- **Ingestion API (Node.js + Express.js)** behind an **AWS Application Load Balancer (ALB)** verifies webhook signatures and atomically registers new events in **PostgreSQL** using a **Transactional Outbox** pattern (`webhook_idempotency`, `webhook_events`, and `webhook_outbox` in one ACID transaction) before returning `202 Accepted`.
- **Outbox Dispatcher (Node.js)** polls pending outbox records and publishes them to **Amazon SQS Standard**, eliminating the dual-write failure between PostgreSQL and SQS.
- **Background Workers (Node.js)** long-poll SQS, compress payloads with gzip, write idempotently to **Amazon S3** using deterministic, Hive-partitioned object keys, and mark events `PROCESSED` in **PostgreSQL**.
- **Delivery Guarantee:** The system provides **at-least-once delivery with idempotent processing**, achieving **reliable, effectively-once processing** without claiming impossible end-to-end exactly-once network delivery.

---

## 2. Problem Statement

Modern applications rely on third-party webhooks (e.g., payment processors, messaging providers, partner integrations) for real-time event notifications. Designing an ingestion pipeline for **1 TB/day** introduces three core challenges:

1. **Duplicate Events:** Webhook producers retry aggressively on timeouts or `5xx` responses, often sending concurrent duplicates or out-of-order retries.
2. **Scale & Burstiness:** At 1 TB/day (~100M events/day at 10 KB average), traffic spikes (5x–10x) can overwhelm synchronous storage writes and relational databases.
3. **Fast Acknowledgment vs. Reliability:**
   - Writing directly to S3 during the HTTP request risks timeouts and retry storms when S3 latency spikes.
   - Writing to PostgreSQL and then calling SQS directly introduces a **dual-write failure** if the API crashes between the two operations.

**Goal:** Acknowledge valid webhooks quickly (`< 150 ms` target), deduplicate concurrent and retried events atomically, prevent dual-write data loss, and durably archive all payloads in Amazon S3.

---

## 3. Functional Requirements

1. **Webhook Ingestion Endpoint:** Expose `POST /webhooks/:source` to accept JSON webhook payloads from external providers.
2. **Authentication & Signature Verification:** Verify request authenticity per source (HMAC-SHA256 signatures and timestamp replay checks) before accepting payloads.
3. **Duplicate Detection & Idempotency:** Identify duplicate webhook events using a unique `(source, idempotency_key)` pair and prevent duplicate processing, even under concurrent requests or retries across date boundaries.
4. **Reliable Asynchronous Buffering:** Persist accepted events atomically using a PostgreSQL Transactional Outbox and buffer them in Amazon SQS before worker processing.
5. **Reliable S3 Storage:** Persist all accepted webhook payloads in Amazon S3 with gzip compression, structured partitioning, and metadata.
6. **Retries & Dead Letter Handling:** Retry transient worker failures with exponential backoff and route unrecoverable messages to a Dead Letter Queue (DLQ).
7. **Lifecycle Tracking:** Track event states (`RECEIVED`, `QUEUED`, `PROCESSING`, `PROCESSED`, `FAILED`) in PostgreSQL for operational visibility and auditing.

---

## 4. Non-Functional Requirements

| Category | Requirement | Target / Design Approach |
| :--- | :--- | :--- |
| **Throughput** | Ingest ~1 TB/day | ~11.57 MB/s avg (~1,157 EPS @ 10 KB avg); ~57.87 MB/s at 5x peak |
| **API Latency** | Fast acknowledgment to prevent provider timeouts | Target `< 150 ms` p99 for `POST /webhooks/:source` (single DB transaction) |
| **Durability** | No silent loss of accepted webhooks | ACID PostgreSQL Transactional Outbox + SQS + S3 (11 nines durability) |
| **Availability** | High availability for external producers | Multi-AZ deployment behind ALB; Multi-AZ RDS |
| **Scalability** | Absorb 5x–10x traffic bursts | Stateless API, Outbox Dispatcher, and Worker horizontal scaling |
| **Consistency** | Metadata and S3 objects stay consistent | Deterministic S3 keys + idempotent state transitions |
| **Security** | Protect data in transit and at rest | TLS 1.2+, HMAC verification, SSE-S3/KMS encryption, IAM least privilege |

---

## 5. Assumptions and Constraints

### Explicit Requirement Provided by Rover
- Receive **1 TB/day** of webhook events, deduplicate retries (idempotency), and store events reliably in **Amazon S3**.

### Engineering Assumptions (Not Provided by Rover)
All capacity and sizing numbers below are **estimates derived from these assumptions**, not guaranteed benchmarks:

1. **Daily Volume Units:** **1 TB/day** using decimal units ($1 \text{ TB} = 10^{12} \text{ bytes} = 1{,}000 \text{ GB}$).
2. **Average Payload Size:** **10 KB** ($10{,}000$ bytes) per webhook event on average (5 KB and 50 KB sensitivity is shown in Section 6).
3. **Maximum Payload Size:** Most payloads are under 256 KB; occasional payloads up to **5 MB** are handled via an S3 claim-check pattern because SQS has a 256 KB limit.
4. **Traffic Pattern:** **5x** peak-to-average multiplier during normal daily peaks, and **10x** during burst/recovery events.
5. **Duplicate Rate:** **5%–10%** of incoming requests are duplicates from upstream retries.
6. **Idempotency Retention:** Providers typically retry for 24–72 hours; deduplication keys are retained in PostgreSQL for **30 days**.
7. **Scope:** Proposed architecture for Node.js/Express, PostgreSQL, Amazon SQS, and Amazon S3—not implemented, load-tested, or deployed.

---

## 6. Capacity Estimation

### 6.1 Ingestion Rate & Event Volume

Using decimal units ($1 \text{ TB} = 10^{12} \text{ bytes}$) and $1 \text{ day} = 86{,}400 \text{ seconds}$:

- **Average Data Ingestion Rate:**
  $$\frac{10^{12} \text{ bytes}}{86{,}400 \text{ s}} \approx 11{,}574{,}074 \text{ bytes/s} \approx \mathbf{11.57 \text{ MB/s}} \text{ (}\approx 92.6 \text{ Mbps)}$$

- **Estimated Events Per Day & Events Per Second (EPS) at 10 KB Average Payload:**
  $$\text{Daily Events} = \frac{10^{12} \text{ bytes}}{10{,}000 \text{ bytes/event}} = \mathbf{100{,}000{,}000 \text{ events/day}} \text{ (100M)}$$
  $$\text{Average EPS} = \frac{100{,}000{,}000}{86{,}400 \text{ s}} \approx \mathbf{1{,}157 \text{ events/sec}}$$

### 6.2 Average vs. Peak Traffic & Payload Sensitivity

| Metric | 5 KB Avg Payload | 10 KB Avg Payload (Baseline) | 50 KB Avg Payload |
| :--- | :--- | :--- | :--- |
| **Daily Events** | 200M events/day | **100M events/day** | 20M events/day |
| **Average EPS** | 2,315 req/sec | **1,157 req/sec** | 231 req/sec |
| **Normal Peak EPS (5x)** | 11,574 req/sec | **5,787 req/sec** | 1,157 req/sec |
| **Burst Peak EPS (10x)** | 23,148 req/sec | **11,574 req/sec** | 2,315 req/sec |
| **Average Bandwidth** | 11.57 MB/s (92.6 Mbps) | **11.57 MB/s (92.6 Mbps)** | 11.57 MB/s (92.6 Mbps) |
| **Normal Peak Bandwidth (5x)** | 57.87 MB/s (463 Mbps) | **57.87 MB/s (463 Mbps)** | 57.87 MB/s (463 Mbps) |
| **Burst Bandwidth (10x)** | 115.74 MB/s (926 Mbps) | **115.74 MB/s (926 Mbps)** | 115.74 MB/s (926 Mbps) |

### 6.3 Storage Estimation

- **Amazon S3 (Archived Payloads):**
  - Uncompressed: **1 TB/day** $\rightarrow$ **30 TB/month** $\rightarrow$ **365 TB/year**.
  - Gzip-compressed (assuming a conservative 3:1 compression ratio for JSON): **~333 GB/day** $\rightarrow$ **~10 TB/month** $\rightarrow$ **~122 TB/year**.
- **PostgreSQL (Metadata, Idempotency & Transient Outbox):**
  - `webhook_idempotency` (~200 bytes/row incl. PK & `created_at` index): $100\text{M/day} \times 200\text{ B} \approx 20\text{ GB/day}$ $\rightarrow$ **~600 GB** for 30-day retention.
  - `webhook_events` (~400 bytes/row incl. indexes): $100\text{M/day} \times 400\text{ B} \approx 40\text{ GB/day}$ $\rightarrow$ **~1.2 TB** for 30-day partition retention.
  - `webhook_outbox`: Transient table; published rows are purged frequently (e.g., hourly after short retention), keeping steady-state size small (~10–40 GB).
  - **Total Estimated PostgreSQL Footprint (30-day retention):** **~1.8 TB** (or **~420 GB** with 7-day retention).

### 6.4 Compute & Scaling Estimates (Assumptions)

- **API Tier (Node.js + Express):** Assuming one container (2 vCPU, 4 GB RAM) sustains ~300–500 req/sec for signature verification and a single PostgreSQL transaction:
  - Average load (1,157 EPS): **~4–6 containers**.
  - 5x Peak (5,787 EPS): **~15–20 containers** (auto-scaled on CPU / ALB request count).
- **Outbox Dispatcher:** A small cluster (**2–4 tasks**) batch-publishing 10 messages per `SQS.SendMessageBatch` call (~116 batches/sec avg, ~579 batches/sec at 5x peak).
- **Worker Tier (Node.js):** Assuming each worker processes ~200–400 EPS using SQS batching (`MaxNumberOfMessages = 10`) and concurrent S3 uploads:
  - Average load: **~5–8 workers**.
  - Peak load: **~20–30 workers** (auto-scaled on SQS queue depth and message age).

---

## 7. High-Level Architecture

The system uses an **asynchronous, Transactional Outbox + SQS-buffered pipeline**:

1. **Edge Load Balancing:** **AWS ALB** terminates TLS and distributes `POST /webhooks/:source` traffic across stateless **Node.js + Express** API containers.
2. **Signature Check & Atomic Acceptance:** The API validates the HMAC-SHA256 signature (staging payloads > 200 KB in S3 first), then atomically registers the event and outbox record in **PostgreSQL** before returning `202 Accepted` (or `200 OK` for duplicates).
3. **Outbox Dispatch:** A background **Outbox Dispatcher** polls pending outbox rows and publishes them to **Amazon SQS Standard**, eliminating API-to-SQS dual-write loss.
4. **Worker Processing & S3 Archival:** Stateless **Node.js Workers** poll SQS, claim the event in PostgreSQL, gzip-compress the payload, upload it to a deterministic **Amazon S3** key, and mark the event `PROCESSED`.
5. **Dead Letter Queue (DLQ):** Poison messages failing 5 attempts move to an **SQS DLQ** with CloudWatch alarms for investigation and replay.

---

## 8. Mermaid Architecture Diagrams

### 8.1 Overall System Architecture

```mermaid
flowchart LR
    P["Webhook Producers"] -->|HTTPS POST| ALB["AWS Application Load Balancer"]
    ALB --> API["Node.js + Express Ingestion API"]
    API -->|"Stage if > 200KB"| S3Stage[("Amazon S3\nstaging/")]
    API -->|"1. Single ACID Tx\n(Idempotency + Event + Outbox)"| PG[("Amazon RDS PostgreSQL")]
    OD["Outbox Dispatcher"] -->|"2. Poll PENDING\n(SKIP LOCKED)"| PG
    OD -->|"3. SendMessageBatch"| SQS["Amazon SQS Standard"]
    OD -->|"4. Mark PUBLISHED / QUEUED"| PG
    SQS -->|"5. Long Poll"| W["Node.js Worker Cluster"]
    S3Stage -.->|"Fetch if staged"| W
    W -->|"6. Claim & Mark PROCESSED"| PG
    W -->|"7. Idempotent PutObject (.json.gz)"| S3[("Amazon S3\nwebhooks/")]
    SQS -->|"After 5 Failures"| DLQ["SQS Dead Letter Queue"]
    DLQ -->|Alert| MON["CloudWatch Alarms & Logs"]
```

### 8.2 Webhook Ingestion Flow (Transactional Outbox)

```mermaid
sequenceDiagram
    autonumber
    participant Producer as Webhook Producer
    participant API as Express Ingestion API
    participant S3 as Amazon S3 (staging/)
    participant PG as PostgreSQL
    participant Disp as Outbox Dispatcher
    participant SQS as Amazon SQS

    Producer->>API: POST /webhooks/{source} (Headers + Raw JSON)
    API->>API: Verify Timestamp & HMAC-SHA256 Signature
    alt Invalid Signature
        API-->>Producer: 401 Unauthorized
    else Valid Signature
        opt Payload > 200 KB
            API->>S3: PutObject staging/YYYY/MM/DD/{event_id}.json
        end
        API->>PG: BEGIN; INSERT INTO webhook_idempotency ... ON CONFLICT DO NOTHING
        alt Row Already Exists (Duplicate)
            PG-->>API: 0 rows returned
            API->>PG: ROLLBACK
            API-->>Producer: 200 OK (status: duplicate)
        else New Event Registered
            API->>PG: INSERT webhook_events (RECEIVED) + INSERT webhook_outbox (PENDING)
            API->>PG: COMMIT
            API-->>Producer: 202 Accepted (event_id)
        end
    end

    Note over Disp,SQS: Asynchronous Outbox Dispatch
    Disp->>PG: SELECT ... FROM webhook_outbox WHERE status='PENDING' FOR UPDATE SKIP LOCKED
    Disp->>SQS: SendMessageBatch(...)
    SQS-->>Disp: Success
    Disp->>PG: UPDATE webhook_outbox='PUBLISHED', webhook_events='QUEUED'
```

### 8.3 Duplicate Detection & Concurrent Request Handling

```mermaid
flowchart TD
    R1["Request A (key: evt_123)"] --> TX{"PostgreSQL Transaction\nINSERT webhook_idempotency\nON CONFLICT DO NOTHING"}
    R2["Request B (key: evt_123)\nConcurrent"] --> TX
    TX -->|"Winner: Row Inserted"| Commit["Insert webhook_events + webhook_outbox\nCOMMIT Transaction"]
    Commit --> R1OK["Return 202 Accepted"]
    TX -->|"Loser: Conflict Detected (0 rows)"| Rollback["ROLLBACK Transaction"]
    Rollback --> R2Dup["Return 200 OK (status: duplicate)"]
```

### 8.4 Worker Processing, Failure & Retry Flow

```mermaid
flowchart TD
    Poll["Worker Long-Polls SQS"] --> Claim["Atomic Claim in webhook_events\n(RECEIVED/QUEUED/FAILED or stale PROCESSING > 60s)"]
    Claim -->|"Already PROCESSED"| Del1["Delete SQS Message (Idempotent Skip)"]
    Claim -->|"Claimed"| CheckSize{"Payload inline\nor in S3 staging?"}
    CheckSize -->|"S3 Staging"| FetchS3["Read from S3 staging/"]
    CheckSize -->|"Inline SQS"| Compress["Gzip Compress Payload"]
    FetchS3 --> Compress
    Compress --> PutS3["PutObject to Deterministic S3 Key\n(webhooks/.../{event_id}.json.gz)"]
    PutS3 -->|"S3 Error"| Fail["Mark status = FAILED\nChangeMessageVisibility (Backoff)"]
    Fail --> RetryCheck{"ReceiveCount <= 5?"}
    RetryCheck -->|"Yes"| Backoff["SQS Redelivers after Delay"]
    RetryCheck -->|"No"| DLQ["Move to SQS DLQ + CloudWatch Alert"]
    PutS3 -->|"S3 Success"| UpdateDB["Update status = PROCESSED, s3_key = ..."]
    UpdateDB -->|"DB Error"| Fail
    UpdateDB -->|"DB Success"| Del2["Delete SQS Message"]
```

---

## 9. Technology Stack and Justification

### 9.1 Node.js + Express.js (API, Outbox Dispatcher & Workers)
- **Why Needed:** Serves the ingestion HTTP endpoint and runs background dispatch/archival workers.
- **Why Selected:** Webhook ingestion is I/O-bound (PostgreSQL, SQS, S3 network calls); Node.js's non-blocking event loop handles high concurrency efficiently and matches the team's stack.
- **Main Benefit:** Fast development velocity and shared language/tooling across API and workers.
- **Limitation / Trade-off:** CPU-heavy work can block the event loop; mitigated with async `zlib.gzip`, a 5 MB payload cap, and horizontal container scaling.

### 9.2 PostgreSQL (Idempotency, Metadata & Transactional Outbox)
- **Why Needed:** Provides atomic duplicate detection under concurrency and prevents API-to-SQS dual-write loss.
- **Why Selected:** Strong ACID transactions and engine-enforced `PRIMARY KEY (source, idempotency_key)` eliminate race conditions without distributed locks.
- **Main Benefit:** Single-transaction durability for deduplication, audit state, and outbox records.
- **Limitation / Trade-off:** Single-primary write ceiling (~10k–20k writes/sec); mitigated via lean tables, daily partitioning on `webhook_events`, and frequent outbox purging.

### 9.3 Amazon SQS Standard (Message Queue) vs. Apache Kafka
- **Why Needed:** Decouples HTTP acceptance from S3 archival so traffic bursts and S3 slowdowns do not cause webhook timeouts.
- **Why Selected:** Managed, zero-ops queue with native visibility timeouts and DLQs. Apache Kafka is avoided in v1 because broker/partition operations add unnecessary complexity for a single-consumer S3 archival pipeline.
- **Main Benefit:** Virtually unlimited throughput with zero cluster management.
- **Limitation / Trade-off:** 256 KB message limit (solved via S3 claim-check for payloads > 200 KB) and at-least-once delivery with best-effort ordering (handled by idempotent workers).

### 9.4 Amazon S3 (Object Storage)
- **Why Needed:** Durable, cost-effective storage for 1 TB/day (30 TB/month) of raw webhook payloads.
- **Why Selected:** 11 nines (99.999999999%) durability, Hive-style partitioning for Athena/Spark analytics, and automated lifecycle tiering.
- **Main Benefit:** Decouples bulk payload storage from PostgreSQL at a fraction of the cost.
- **Limitation / Trade-off:** Per-`PUT` API fees are significant at 100M events/day (see Section 25 for v2 micro-batching).

### 9.5 Redis (Evaluated — Omitted in v1)
- **Why Omitted:** PostgreSQL's `webhook_idempotency` primary key already handles deduplication atomically. Adding Redis in v1 introduces cache-DB consistency edge cases and another stateful cluster to manage. It remains a v2 option for distributed rate limiting.

### 9.6 Docker (Containerization)
- **Why Selected:** Packages API, Outbox Dispatcher, and Worker services consistently for local development and AWS ECS/Fargate deployment.

---

## 10. Complete End-to-End Data Flow

1. **Ingress:** Producer sends `POST /webhooks/stripe` with `X-Webhook-Id`, `X-Webhook-Timestamp`, `X-Webhook-Signature`, and JSON body.
2. **Signature Check:** Express reads raw bytes (`express.raw()`), validates timestamp freshness ($\le 5$ minutes), and verifies the HMAC-SHA256 signature.
3. **Large Payload Staging (If > 200 KB):** API uploads raw body to `s3://bucket/staging/YYYY/MM/DD/{event_id}.json`.
4. **Atomic Registration & Outbox Commit:** Inside a single PostgreSQL transaction:
   - `INSERT INTO webhook_idempotency ... ON CONFLICT (source, idempotency_key) DO NOTHING`.
   - If conflict (0 rows): `ROLLBACK` and return `200 OK (duplicate)`.
   - If new: `INSERT INTO webhook_events` (`RECEIVED`) and `INSERT INTO webhook_outbox` (`PENDING`), then `COMMIT`.
5. **Fast HTTP Response:** Only after `COMMIT` succeeds, API returns `202 Accepted` (target `< 150 ms` p99).
6. **Outbox Dispatch:** Dispatcher polls `webhook_outbox` (`PENDING`), sends batches to SQS Standard, and marks outbox `PUBLISHED` / event `QUEUED`.
7. **Worker Processing:** Worker long-polls SQS, atomically claims the row in `webhook_events` (`PROCESSING`), fetches from `staging/` if needed, gzips the payload, and executes `S3.PutObject` to `webhooks/source=.../year=.../month=.../day=.../hour=.../{event_id}.json.gz`.
8. **Finalize:** Worker updates `webhook_events` to `PROCESSED` with `s3_key` and `processed_at`, then calls `SQS.DeleteMessage`.

---

## 11. Webhook API Design

### Endpoint
`POST /webhooks/:source`

### Request Headers
| Header | Required | Description |
| :--- | :--- | :--- |
| `Content-Type` | Yes | `application/json` |
| `X-Webhook-Id` | Recommended | Unique event ID from the provider (used as idempotency key) |
| `X-Webhook-Timestamp` | Yes | Unix epoch seconds when the webhook was sent |
| `X-Webhook-Signature` | Yes | HMAC-SHA256 hex signature of `${timestamp}.${rawBody}` |

### Example Request
```http
POST /webhooks/stripe HTTP/1.1
Host: webhooks.rover-example.com
Content-Type: application/json
X-Webhook-Id: evt_1N4a2b3c4d5e6f
X-Webhook-Timestamp: 1796300000
X-Webhook-Signature: v1=8f4e2a9c1b7d...

{
  "id": "evt_1N4a2b3c4d5e6f",
  "type": "payment_intent.succeeded",
  "created": 1796300000,
  "data": {
    "amount": 4500,
    "currency": "usd"
  }
}
```

### Responses

**1. Success — New Event (`202 Accepted`)**  
*(Returned only after the PostgreSQL transaction containing `webhook_idempotency`, `webhook_events`, and `webhook_outbox` has committed.)*
```json
{
  "status": "accepted",
  "eventId": "7b2e4d10-9c3a-4f8b-8a1e-2d3f4a5b6c7d",
  "source": "stripe",
  "idempotencyKey": "evt_1N4a2b3c4d5e6f"
}
```

**2. Duplicate Event (`200 OK`)**
```json
{
  "status": "duplicate",
  "source": "stripe",
  "idempotencyKey": "evt_1N4a2b3c4d5e6f",
  "message": "Event already received"
}
```

**3. Authentication / Signature Failure (`401 Unauthorized`)**
```json
{
  "error": "invalid_signature",
  "message": "Webhook signature verification failed or timestamp expired"
}
```

**4. Payload Validation Failure (`400 Bad Request`)**
```json
{
  "error": "invalid_payload",
  "message": "Request body must be valid JSON"
}
```

**5. Transient Dependency Failure (`503 Service Unavailable`)**
```json
{
  "error": "service_unavailable",
  "message": "Temporary ingestion error, please retry"
}
```

---

## 12. Authentication and Signature Verification

1. **Raw Body Preservation:** Express captures the exact raw byte buffer using `express.raw({ type: 'application/json', limit: '5mb' })` *before* `JSON.parse()`, because re-serializing JSON can alter whitespace or key order and break HMAC verification.
2. **Replay Protection:** Reject requests where `|current_unix_time - X-Webhook-Timestamp| > 300` seconds (5 minutes).
3. **HMAC-SHA256 Verification:** Look up the source's secret (cached in memory with periodic refresh from AWS Secrets Manager), compute `crypto.createHmac('sha256', secret).update(`${timestamp}.${rawBody}`).digest('hex')`, and compare using `crypto.timingSafeEqual()` to prevent timing attacks.

---

## 13. Duplicate Event Detection

- **Primary Key Extraction:** Extract the provider's unique event identifier from `X-Webhook-Id` (or a source-specific JSON field such as `body.id`).
- **Fallback Key:** When a provider does not supply an event ID, compute `SHA-256(source + ":" + rawBody)`. *(Limitation: two legitimately distinct events with byte-for-byte identical payloads and no ID/timestamp would collide; onboarding guidelines should require provider event IDs whenever possible.)*
- **Composite Scope:** Always scope uniqueness by `(source, idempotency_key)` so an ID from `stripe` cannot collide with an ID from `twilio`.

---

## 14. Idempotency & Delivery Semantics

Distributed systems cannot guarantee magical end-to-end "exactly-once" network delivery. Instead, this architecture achieves **reliable, effectively-once processing** through three layers:

1. **Atomic Registration (PostgreSQL):** `webhook_idempotency` enforces `PRIMARY KEY (source, idempotency_key)`, guaranteeing that at most one `webhook_events` + `webhook_outbox` record is created per unique event.
2. **At-Least-Once Queue Delivery (Outbox + SQS Standard):** The Outbox Dispatcher may occasionally publish a message twice if it crashes after `SQS.SendMessageBatch` before committing `PUBLISHED`, and SQS Standard itself provides at-least-once delivery. Duplicate SQS messages are expected.
3. **Idempotent Workers & Deterministic S3 Keys:**
   - Workers atomically claim events in `webhook_events` and skip any event already marked `PROCESSED`.
   - Workers write to a **deterministic S3 key** (`.../{event_id}.json.gz`), so a retried upload overwrites the exact same object with identical bytes rather than creating duplicate S3 objects.

---

## 15. Concurrent Request and Race Condition Handling

**Scenario:** Two identical requests (`evt_123` from `stripe`) hit two Express containers at the exact same millisecond.

1. Both containers start a PostgreSQL transaction and execute:
   ```sql
   INSERT INTO webhook_idempotency (source, idempotency_key, event_id)
   VALUES ($1, $2, $3)
   ON CONFLICT (source, idempotency_key) DO NOTHING
   RETURNING event_id;
   ```
2. PostgreSQL acquires an index lock on `(source, idempotency_key)` for microseconds:
   - **Container A** wins, receives `event_id`, inserts into `webhook_events` and `webhook_outbox`, executes `COMMIT`, and returns `202 Accepted`.
   - **Container B** waits briefly until Container A commits, sees the conflict (`0 rows`), executes `ROLLBACK`, and returns `200 OK (duplicate)`.
3. **Result:** Only one outbox record is created, no distributed locks are needed, and both callers receive deterministic responses.

---

## 16. Message Queue & Transactional Outbox Architecture

- **Transactional Outbox (`webhook_outbox`):** Decouples HTTP acceptance from SQS availability. Even if SQS experiences a brief outage, the API continues accepting webhooks into PostgreSQL, and the Outbox Dispatcher drains the backlog once SQS recovers.
- **Queue Type:** **Amazon SQS Standard Queue** (high throughput, virtually unlimited TPS).
- **256 KB Limit & S3 Claim-Check:** SQS enforces a hard **256 KB** message limit. Payloads $> 200\text{ KB}$ are uploaded to `s3://bucket/staging/YYYY/MM/DD/{event_id}.json` by the API, and `webhook_outbox` / SQS carries only the `s3_staging_key` reference.
- **Long Polling & Batching:** Workers set `WaitTimeSeconds = 20` and `MaxNumberOfMessages = 10`.
- **Visibility Timeout:** Set to **60 seconds** (exceeding normal worker processing time). If a worker crashes mid-flight, SQS automatically makes the message visible again after 60 seconds.
- **Dead Letter Queue (DLQ):** Configured with `maxReceiveCount = 5` to isolate poison messages in `webhooks-dlq`.

---

## 17. Background Worker Architecture

- **Stateless Node.js Containers:** Poll SQS continuously on ECS Fargate / EC2.
- **Idempotent Claim Query:**
  ```sql
  UPDATE webhook_events
  SET status = 'PROCESSING', attempts = attempts + 1, updated_at = NOW()
  WHERE id = $1
    AND received_at = $2
    AND (
      status IN ('RECEIVED', 'QUEUED', 'FAILED')
      OR (status = 'PROCESSING' AND updated_at < NOW() - INTERVAL '60 seconds')
    )
  RETURNING *;
  ```
  If `status` is already `PROCESSED`, the worker skips S3 upload and deletes the SQS message immediately.
- **Graceful Shutdown (`SIGTERM`):** Stops polling new SQS messages, completes in-flight S3/DB calls, and exits cleanly.

---

## 18. Amazon S3 Storage Design

### 18.1 Deterministic Object Key & Partitioning
```text
s3://rover-webhooks-prod/webhooks/source={source}/year={YYYY}/month={MM}/day={DD}/hour={HH}/{event_id}.json.gz
```
- **Deterministic Key (`{event_id}.json.gz`):** Retried worker uploads overwrite the exact same key, preventing duplicate S3 objects.
- **Hive-Style Partitioning:** Enables partition pruning in **Amazon Athena**, **Presto**, or **Spark** and distributes prefixes evenly across S3.

### 18.2 Compression & Metadata
- **Gzip Compression:** `Content-Encoding: gzip`, `Content-Type: application/json` (~3:1 compression ratio for JSON).
- **Object Metadata:** `x-amz-meta-event-id`, `x-amz-meta-source`, `x-amz-meta-idempotency-key`, `x-amz-meta-received-at`.

### 18.3 Lifecycle Policies
- **`webhooks/` (Archive):**
  - Days 0–30: `S3 Standard`
  - Days 31–90: `S3 Standard-IA`
  - Days 91+: `S3 Glacier Instant Retrieval` / `Glacier Flexible Retrieval`
- **`staging/` (Claim-Check > 200 KB):**
  - **Expire/delete after 7 days** automatically (cleans up both processed staging files and any orphaned files from aborted API requests).

---

## 19. PostgreSQL Schema and Indexes

### Partitioning & Global Uniqueness Design
In PostgreSQL, any `UNIQUE` constraint on a partitioned table **must include the partition key** (`received_at`). However, an upstream webhook retry can arrive across a midnight UTC or month boundary, which would bypass a per-day unique constraint.

To solve this cleanly, the schema separates **global idempotency** from **partitioned audit history**:
1. **`webhook_idempotency`**: Unpartitioned table with `PRIMARY KEY (source, idempotency_key)` guaranteeing global uniqueness across all time boundaries. Old keys (> 30 days) are purged in batches using `idx_webhook_idempotency_created_at`.
2. **`webhook_events`**: Range-partitioned by day on `received_at`. Old partitions (> 30 days) are dropped instantaneously via `DROP TABLE` with zero `VACUUM` overhead.
3. **`webhook_outbox`**: Stores pending SQS payloads/references until published, then purged frequently to stay small.

```sql
-- 1. Global Idempotency Guard (Unique across all date/partition boundaries)
CREATE TABLE webhook_idempotency (
    source           VARCHAR(64)  NOT NULL,
    idempotency_key  VARCHAR(255) NOT NULL,
    event_id         UUID         NOT NULL,
    created_at       TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    PRIMARY KEY (source, idempotency_key)
);

CREATE INDEX idx_webhook_idempotency_created_at
    ON webhook_idempotency (created_at);

-- 2. Partitioned Event Lifecycle & Audit Table (Daily Partitions)
CREATE TABLE webhook_events (
    id                 UUID         NOT NULL,
    source             VARCHAR(64)  NOT NULL,
    idempotency_key    VARCHAR(255) NOT NULL,
    status             VARCHAR(20)  NOT NULL DEFAULT 'RECEIVED',
        -- 'RECEIVED', 'QUEUED', 'PROCESSING', 'PROCESSED', 'FAILED'
    payload_size_bytes INTEGER      NOT NULL,
    s3_bucket          VARCHAR(128),
    s3_key             VARCHAR(512),
    attempts           INTEGER      NOT NULL DEFAULT 0,
    last_error         TEXT,
    received_at        TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    processed_at       TIMESTAMPTZ,
    updated_at         TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    PRIMARY KEY (id, received_at)
) PARTITION BY RANGE (received_at);

CREATE INDEX idx_webhook_events_source_status
    ON webhook_events (source, status, received_at DESC);

-- 3. Transactional Outbox (Eliminates API-to-SQS dual-write loss)
CREATE TABLE webhook_outbox (
    id              BIGSERIAL    PRIMARY KEY,
    event_id        UUID         NOT NULL,
    source          VARCHAR(64)  NOT NULL,
    received_at     TIMESTAMPTZ  NOT NULL,
    payload_json    BYTEA,       -- Populated for <= 200 KB payloads; NULL if staged in S3
    s3_staging_key  VARCHAR(512),-- Populated for > 200 KB payloads
    status          VARCHAR(20)  NOT NULL DEFAULT 'PENDING', -- 'PENDING', 'PUBLISHED'
    created_at      TIMESTAMPTZ  NOT NULL DEFAULT NOW(),
    published_at    TIMESTAMPTZ
);

-- Partial index keeps outbox polling fast by indexing only PENDING rows
CREATE INDEX idx_webhook_outbox_pending
    ON webhook_outbox (id)
    WHERE status = 'PENDING';
```

### Why Key Columns and Indexes Exist
- `PRIMARY KEY (source, idempotency_key)` on `webhook_idempotency`: Atomically prevents concurrent or cross-midnight duplicate ingestion.
- `idx_webhook_idempotency_created_at`: Supports fast batch purging of keys older than 30 days.
- `PARTITION BY RANGE (received_at)` on `webhook_events`: Allows instant `DROP TABLE` of 100M-row daily partitions without vacuum bloat.
- `idx_webhook_outbox_pending` (Partial Index): Indexes only `PENDING` rows so the Outbox Dispatcher query stays fast regardless of table history.

---

## 20. Retry Mechanism and Dead Letter Queue

1. **Visibility Timeout + Exponential Backoff:** On worker failure (e.g., S3 `503`), the worker updates `webhook_events.status = 'FAILED'`, records `last_error`, and calls `SQS.ChangeMessageVisibility` with exponential backoff + jitter:
   $$\text{Delay} = \min(900, 10 \times 2^{\text{attempt}}) + \text{jitter}$$
   *(e.g., ~20s $\rightarrow$ 40s $\rightarrow$ 80s $\rightarrow$ 160s $\rightarrow$ 320s, capped at 15 minutes).*
2. **Dead Letter Queue (DLQ):** After `maxReceiveCount = 5` failed deliveries, SQS automatically moves the message to `webhooks-dlq` (14-day retention). Engineers inspect the failure, deploy a fix if needed, and run an **SQS DLQ Redrive**.

---

## 21. Failure Recovery and Data Loss Prevention

| Failure Scenario | Impact & Recovery Mechanism |
| :--- | :--- |
| **API crashes BEFORE DB `COMMIT`** | Transaction rolls back automatically; producer receives `5xx`/reset and retries. Any orphaned `staging/` S3 object (> 200 KB) is removed by the 7-day lifecycle rule. |
| **SQS is temporarily down when API accepts event** | API still commits to PostgreSQL (`webhook_outbox = 'PENDING'`) and returns `202 Accepted`. Outbox Dispatcher retries publishing until SQS recovers—**zero dual-write loss**. |
| **Outbox Dispatcher crashes AFTER `SQS.SendMessageBatch`, BEFORE marking `PUBLISHED`** | Dispatcher re-publishes the `PENDING` row on restart. Workers handle the duplicate SQS message idempotently. |
| **Worker crashes AFTER `S3.PutObject`, BEFORE marking `PROCESSED`** | SQS 60-second visibility timeout expires $\rightarrow$ another worker reclaims the stale `PROCESSING` row $\rightarrow$ overwrites the exact same deterministic S3 key $\rightarrow$ marks `PROCESSED` $\rightarrow$ deletes SQS message. |
| **PostgreSQL Primary Fails** | RDS Multi-AZ fails over to synchronous standby (~30–60s). API returns `503` during failover so producers retry. |

---

## 22. Scalability and Performance Optimization

- **Horizontal Auto-Scaling:** Scale API containers on CPU / ALB request count; scale Workers on SQS `ApproximateNumberOfMessagesVisible` and `ApproximateAgeOfOldestMessage`.
- **Connection Pooling:** Use `pg.Pool` in Node.js and **Amazon RDS Proxy** when scaling to many containers to prevent exhausting PostgreSQL `max_connections`.
- **Batching & Compression:** `SQS.SendMessageBatch` (dispatcher), `MaxNumberOfMessages=10` + `DeleteMessageBatch` (workers), and gzip compression (~70% S3 storage savings).

---

## 23. Security Considerations

1. **In-Transit Encryption:** TLS 1.2+ enforced at ALB and for all AWS SDK / RDS connections.
2. **At-Rest Encryption:** S3 `SSE-S3` or `SSE-KMS`, RDS storage encryption, SQS SSE.
3. **Authentication:** Per-source HMAC-SHA256 secrets stored in **AWS Secrets Manager** + 5-minute timestamp replay window.
4. **IAM Least Privilege:** API can only write to `staging/`; Dispatcher can only `sqs:SendMessage`; Workers can only read `staging/`, poll/delete SQS, and write `webhooks/`.
5. **Network & Log Hygiene:** Private VPC subnets for API, Dispatcher, Workers, and RDS; never log raw webhook payloads (may contain PII/PCI data).

---

## 24. Monitoring, Logging, and Alerting

- **Structured JSON Logs (CloudWatch):** Log `event_id`, `source`, `status`, `latency_ms`, and `attempt` (never raw bodies).
- **Critical Alarms:**
  - **DLQ:** `ApproximateNumberOfMessagesVisible > 0` on `webhooks-dlq` (immediate alert).
  - **Outbox Lag:** Count or age of `webhook_outbox` rows in `PENDING` > 60 seconds.
  - **SQS Lag:** `ApproximateAgeOfOldestMessage` > 5 minutes.
  - **API:** `5xx` rate > 1% or p99 latency > 250 ms.
  - **RDS:** CPU > 80%, connections > 80%, free storage < 20%.

---

## 25. Cost Considerations

Rough monthly AWS cost estimates for **1 TB/day (100M events/day)** *(estimates vary by region)*:

| Component | Usage Estimate | Est. Monthly Cost |
| :--- | :--- | :--- |
| **Amazon S3 (Standard)** | ~10 TB/month (gzipped 3:1) + 3B `PUT` requests (1 object/event) | ~$230 storage + ~$15,000 `PUT` requests |
| **Amazon SQS Standard** | ~3B messages/month (batched 10:1 $\approx$ 600M API requests) | ~$240/month |
| **RDS PostgreSQL (Multi-AZ)** | `db.r6g.xlarge` + ~1.8 TB gp3 storage | ~$650–$900/month |
| **ECS Fargate (API + Dispatcher + Workers)** | ~12–18 average tasks | ~$450–$750/month |

> [!TIP]
> **Primary Cost Optimization (Micro-Batching):** At 3 billion events/month, writing **1 S3 object per event** costs **~$15,000/month** in S3 `PUT` fees ($0.005 per 1,000 PUTs). In v2, workers can **micro-batch** 100–500 events into a single `.jsonl.gz` S3 object every few seconds, cutting S3 `PUT` costs by **100x–500x** (down to **~$30–$150/month**). v1 keeps 1 object per event for simplicity and per-event deterministic idempotency.

---

## 26. Trade-offs and Limitations

1. **Effectively-Once vs. Exactly-Once:** True end-to-end exactly-once network delivery is impossible. We combine atomic PostgreSQL registration, at-least-once SQS delivery, and idempotent S3 writes to achieve reliable, effectively-once processing.
2. **S3 `PUT` Cost vs. Simplicity:** 1 S3 object per event simplifies deterministic idempotency and per-event replay, at higher `PUT` cost than micro-batching.
3. **SQS Ordering:** Standard SQS does not guarantee strict FIFO ordering across events.
4. **PostgreSQL Write Ceiling:** Beyond ~10 TB/day (~11,574+ EPS avg), a single PostgreSQL primary would hit write IOPS limits and require sharding or moving `webhook_idempotency` to DynamoDB.

---

## 27. Future Improvements

1. **Worker Micro-Batching (`.jsonl.gz`):** Group 100–500 events per S3 object to reduce S3 `PUT` costs by >99%.
2. **DynamoDB for Idempotency:** Migrate `webhook_idempotency` to DynamoDB with native TTL if write throughput exceeds PostgreSQL's single-primary ceiling.
3. **Per-Source Rate Limiting:** Add Redis-backed token-bucket rate limiting if noisy partners threaten ingestion capacity.
4. **Internal Replay Dashboard:** Build a Next.js admin UI to search `webhook_events`, inspect DLQ items, and trigger replays.

---

## 28. Conclusion

This proposed architecture satisfies the **1 TB/day Webhook Ingestion** requirements using a pragmatic, maintainable stack (**Node.js/Express**, **PostgreSQL**, **Amazon SQS**, and **Amazon S3**). By pairing global idempotency (`webhook_idempotency`) with a **Transactional Outbox** (`webhook_outbox`), **daily-partitioned audit metadata** (`webhook_events`), and **deterministic S3 object keys**, the design eliminates dual-write data loss, handles concurrent retries safely, and scales horizontally without unnecessary operational complexity.
