
# **1. Client SDK**


##  1.1 Overview
-   The SDK integrates into both the frontend (browser/mobile) and backend (Node.js, Python, Go).
-   Purpose: capture errors (JS exceptions, network errors, runtime errors, uncaught exceptions), enrich them with context (release, environment, user), and send to `POST /v1/ingest`.

**Figure 1 — System Overview (SDK → Backend Platform → Storage → Dashboard)**
```mermaid 
graph TD
    %% External components
    SDK[SDK Clients] --> API[Ingestion API]
    Dashboard[Dashboard/UI] --> Query[Query API]
    Integrations[Integrations] --> Query
    
    %% Core flow
    API --> Bus["Message Bus/Stream
    (Kafka/SQS/PubSub)"]
    Bus --> Processor["Processor
    • Enrichment
    • Dedup
    • Fingerprint
    • Symbolication
    • Sampling
    • Routing"]
    
    %% Storage layer
    Processor --> Writers[Storage Writers]
    Writers --> Hot[(Hot Storage)]
    Writers --> Index[(Index Storage)]
    Writers --> Cold[(Cold Storage)]
    Writers --> Aggregates[(Aggregates)]
    
    %% Metadata and config
    Metadata[("Metadata API/DB
    • Orgs/Projects/Users
    • API Keys
    • Alert Rules
    • RBAC")] -.-> API
    Metadata -.-> Processor
    Metadata -.-> Query
    Metadata -.-> Alerting
    
    %% Query system
    Query --> Hot
    Query --> Index
    Query --> Cold
    Query --> Aggregates
    Query --> QPlan[Query Planner]
    
    %% Alerting
    Processor --> Alerting["Alerting Service
    • Rule Evaluation
    • Notification Sending"]
    Metadata -.-> Alerting
    Alerting --> Notifications[" Notifications
    Email/Slack/etc"]
    
    %% Styling
    classDef external fill:#e1f5fe
    classDef core fill:#fff3e0
    classDef storage fill:#f3e5f5
    classDef metadata fill:#e8f5e8
    
    class SDK,Dashboard,Integrations,Notifications external
    class API,Bus,Processor,Writers,Alerting,Query,QPlan core
    class Hot,Index,Cold,Aggregates storage
    class Metadata metadata
```


----------

## 1.2 Requirements
-   Automatic error collection.
-   Context (release, environment, user, service, request).
-   Reliable delivery: batching, retries, offline cache (mobile).
-   Easy integration, lightweight footprint.
-   Security: Project Token (write-only).

----------


## 1.3 Chosen Approach

We integrate the **OpenTelemetry SDK** for both web and backend applications, and on top of it build our own lightweight layer — the **Error Collector Service**.
This service encapsulates all the logic for event collection and delivery:
-   loads the required OTel packages and instrumentations,
-   implements batching, retries, compression, PII filters, idempotency,
-   formats the payload into a unified structure,
-   calls our `Ingestion API` (`POST /v1/ingest`) for further error processing on the backend.

### Used Packages

- **Frontend (browser):**  
  [`@opentelemetry/sdk-browser`](https://www.npmjs.com/package/@opentelemetry/sdk-browser),  
  [`@opentelemetry/instrumentation-fetch`](https://www.npmjs.com/package/@opentelemetry/instrumentation-fetch),  
  [`@opentelemetry/instrumentation-xml-http-request`](https://www.npmjs.com/package/@opentelemetry/instrumentation-xml-http-request).

- **Backend (Node.js):**  
  [`@opentelemetry/sdk-node`](https://www.npmjs.com/package/@opentelemetry/sdk-node),  
  [`@opentelemetry/instrumentation-http`](https://www.npmjs.com/package/@opentelemetry/instrumentation-http).

- **Mobile (optional later):** OTel SDK for iOS/Android.


### Why This Approach
-   The OpenTelemetry SDK provides a ready-made set of tools for event collection across different platforms.
-   Our **Error Collector Service** wraps them and acts as a unified client agent, ensuring reliable delivery and security.
-   This keeps the architecture simple: Application → Error Collector Service → Ingestion API.


----------

## 1.4 Key Mechanics
-   **Batching** — групування подій.
-   **Compression** — gzip.
-   **Retries + Backoff** — повтор при збоях.
-   **Offline cache** — для мобільних.
-   **Event ID (idempotency)** — щоб уникати дублікатів.
-   **PII filters** — чутливі дані маскуються ще на клієнті.
-   **Limits** — розмір batch (≤256KB), частота (N=50 або 5с).

----------


## 1.5 Data Protocol

-   **Endpoint:** `POST /v1/ingest`
-   **Transport:** HTTPS
-   **Headers:**
    -   `Authorization: Bearer <project_token>`
    -   `Content-Type: application/json`
    -   `Content-Encoding: gzip` _(optional, if the body is compressed)_
        
-   **Response:**
    -   `202 Accepted` — events successfully queued
    -   `400 Bad Request` — schema/validation error
    -   `401/403` — invalid or insufficient token
    -   `413 Payload Too Large` — request exceeds size limits
    -   `429 Too Many Requests` — rate limit exceeded
    -   `5xx` — temporary server error (SDK retries)
-   **Limits (recommended):** `≤ 256 KB` per request, `≤ 50` events per batch.
-   **Idempotency:** each event must have a unique `event_id` (ULID/UUIDv7). Duplicates within the deduplication window are discarded.
Payload Example:
 ```bash
 {
  "sdk": "browser",               // "browser" | "node" | "ios" | "android"
  "project_id": "proj_123",
  "events": [
    {
      "event_id": "01J93Z2Q2Y7T3H2W8W8W",
      "timestamp": "2025-08-27T12:34:56Z",
      "level": "error",           // error | fatal | warn | info
      "platform": "web",          // web | node | mobile
      "message": "Cannot read property 'x' of undefined",
      "exception": { "type": "TypeError", "stack": ["..."] },
      "context": { "release": "1.2.3", "env": "prod", "service": "checkout" },
      "user": { "id": "u_1" },    // PII — only allowlisted fields
      "tags": { "browser": "chrome" }
      // optional: "request": { "method":"GET","url":"/cart","id":"req-123" },
      // optional: "breadcrumbs": [{ "t":"click","ts":"...","d":"#buy" }]
    }
  ]
}
 ```

----------

## 1.6 Benefits
-   **Quick Start** — leveraging existing OpenTelemetry SDKs reduces development time.
-   **Cross-Platform** — a unified approach for frontend (web, mobile) and backend (Node.js, other languages).
-   **Reliability** — batching, retries, idempotency, and PII filters minimize data loss and ensure security.
-   **Standards-Based** — built on OpenTelemetry, an industry-standard solution.
-   **Scalability** — easily extendable to new languages/platforms or additional functionality in the future.


# 2. Backend Platform (“container with all core logic”)

## 
### 2.1 Architectural Components (Services)
1.  **Ingestion API** — receives event batches from SDKs.
2.  **Message Bus / Stream** — queue for reliable delivery (Kafka/SQS/PubSub).
3.  **Processor (Enrichment & Routing)** — normalization, deduplication, fingerprinting, symbolication, sampling, routing.
4.  **Storage Writers** — writes to Hot/Index/Cold stores, updates aggregates.
5.  **Metadata API/DB** — manages orgs/projects/users, API keys, alert rules, RBAC.
6.  **Alerting Service** — evaluates rules and sends notifications.
7.  **Query API** — serves dashboard/integrations, includes query planner.

**Figure 2 — Backend Processing Flow (Ingestion → Processor → Storage → Alerts → Query API)**

```mermaid 
flowchart TD
    Start([SDK sends batch of events]) --> API[Ingestion API]
    
    API --> Auth{Validate API key}
    Auth -->|Valid| Bus[Message Bus]
    Auth -->|Invalid| Reject[Reject request]
    
    Bus --> Proc[Processor]
    Proc --> Enrich[Enrichment & Normalization]
    Enrich --> Dedup[Deduplication]
    Dedup --> Finger[Fingerprinting]
    Finger --> Symbol[Symbolication]
    Symbol --> Sample[Sampling]
    Sample --> Route[Routing]
    
    Route --> Writers[Storage Writers]
    Writers --> Hot[Hot Storage]
    Writers --> Index[Index Storage]
    Writers --> Cold[Cold Storage]
    
    Route --> AlertEval{Alert rules match?}
    AlertEval -->|Yes| SendAlert[Send notification]
    AlertEval -->|No| NoAlert[No alert]
    SendAlert --> End1([Processing complete])
    NoAlert --> End1
    
    %% Query flow
    QueryStart([Dashboard/Integration request]) --> QueryAPI[Query API]
    QueryAPI --> AuthQ{Check permissions}
    AuthQ -->|Denied| RejectQ[Access denied]
    AuthQ -->|Granted| Plan[Query Planner]
    
    Plan --> QueryHot[Query Hot Storage]
    Plan --> QueryIndex[Query Index Storage]
    Plan --> QueryCold[Query Cold Storage]
    
    QueryHot --> Merge[Merge results]
    QueryIndex --> Merge
    QueryCold --> Merge
    
    Merge --> Return[Return formatted data]
    Return --> EndQ([Response sent])
    
    %% Metadata connections
    Metadata[(Metadata API/DB)] -.-> Auth
    Metadata -.-> Proc
    Metadata -.-> AlertEval
    Metadata -.-> AuthQ
    
    %% Styling
    classDef startEnd fill:#e8f5e8,stroke:#4caf50,stroke-width:2px
    classDef process fill:#fff3e0,stroke:#ff9800,stroke-width:2px
    classDef storage fill:#f3e5f5,stroke:#9c27b0,stroke-width:2px
    classDef decision fill:#e3f2fd,stroke:#2196f3,stroke-width:2px
    classDef alert fill:#ffebee,stroke:#f44336,stroke-width:2px
    
    class Start,QueryStart,End1,EndQ,Return startEnd
    class API,Proc,Enrich,Dedup,Finger,Symbol,Sample,Route,Writers,QueryAPI,Plan,Merge process
    class Hot,Index,Cold,Metadata storage
    class Auth,AuthQ,AlertEval decision
    class SendAlert,Reject,RejectQ,NoAlert alert
```

## 2.2 Ingestion API


**Purpose.** First entry point: authentication, rate limiting, validation, PII scrub, enqueueing. Responds quickly (`202`).  
**Technologies.** NestJS + Fastify, Redis (rate limiting), Joi/Zod/JSON-Schema, NGINX/CloudFront in front of the app.  
**Input/Output.**
-   **Input:** `POST /v1/ingest` (see section 1.5).
-   **Output:** push into `events` topic/queue (key = `project_id`), payload = normalized batch.
    
**Processing steps (per batch):**
1.  **Auth:** `project_token` → `project_id` (lookup in Metadata DB/cache).
2.  **Rate limit/Quota:** token-bucket on `project_id` (e.g., 100 rps + burst 200).
3.  **Validation:** JSON schema (required fields, max sizes).
4.  **PII scrub:** deny-by-default + allowlist (`user.id`, `tags.*`, …).
5.  **Tenant tag:** add `tenant_id`, `project_id`, `received_at`.
6.  **Enqueue:** send events to Message Bus (at-least-once).
7.  **Response:** `202 {accepted, rejected}` + reasons for rejected (if any).

**Scalability/Resilience.**
-   Stateless; HPA scaling by CPU/RPS.
-   Backpressure: if queue unavailable → return 503 or degrade into “buffer mode” (short local buffer + drop oldest).

## 2.3 Message Bus / Stream


**Purpose.** Decouples ingestion from processing, ensures reliable delivery.
**Options.**
-   **Kafka** (production): partitions by `project_id`, at-least-once semantics, high throughput.
-   **AWS SQS** (MVP/cloud): simpler management, no dedicated infrastructure.
-   **GCP Pub/Sub** (GCP equivalent).
    
**Configuration.**
-   Topic `events` (key=`project_id`) → consumed by `processor` consumer group.
-   Topic `alerts` (internal notifications emitted after processing).
-   Topic `dead_letter_events` (DLQ) for irrecoverable errors.

## 2.4 Processor (Enrichment & Routing)


**Purpose.** The core of the pipeline: consumes events from the queue, enriches and normalizes them, determines storage targets, and evaluates alerts.

**Technologies.** NestJS worker / Node.js consumer (kafkajs | SQS consumer), Redis for fast lookups, optional gRPC/HTTP calls to a Source Maps Service.

**Pipeline (per event):**
1.  **Idempotency/Dedup.** Check `event_id` within a short time window:
    -   Redis Set/Bloom (TTL ~1–6h) or ClickHouse Replacing/MergeTree by key.
        
2.  **Normalization.** Apply unified schema, convert timestamps to UTC, derive `platform`, `env`, `release`.
    
3.  **Stacktrace parse & symbolication.**
    -   If `platform=web` and `release` + source maps are available, call **Source Maps Service** to map stack frames into readable files/lines.
        
4.  **Fingerprint.** Compute unique error fingerprint:
    -   Hash of (`exception.type`, normalized stack frames without line numbers, top-N frames, service, env).
        
5.  **Sampling.**
    -   Global: e.g., 100% for `error|fatal`, 10% for `warn|info`.
    -   Rule-based: specific endpoints/services can override sampling rate.
        
6.  **Routing.**
    -   **Hot Store** — all events (retention 7–30 days).
    -   **Index Store** — sampled subset for search.
    -   **Cold Store** — full raw JSONL/Parquet for long-term retention.
    
7.  **Issue counters.** Update aggregates/metrics per `fingerprint` (first_seen, last_seen, counts per 1h/24h/7d).
8.  **Alert evaluation.** Fetch rules for `project_id`, evaluate against counters, and if triggered, emit into `alerts` topic.
    
**Scalability/Resilience.**
-   Horizontal scaling by partitions (Kafka) or consumer concurrency (SQS).
-   Transactional semantics:
    -   **Kafka:** read → process → write (Hot/Index/Cold) → commit offset.        
    -   **SQS:** visibility timeout + delete on success.


## 2.5 Storage Layer

### 2.5.1 Hot Store (fast queries, 7–30 days retention)

**Options:** ClickHouse (recommended), BigQuery (GCP).  
**Schema (simplified):**

-   `events` (MergeTree):
    -   keys: `(tenant_id, project_id, toDate(timestamp))`
    -   cols: `event_id`, `timestamp`, `level`, `platform`, `message`, `exception_json`, `context_json`, `user_id`, `tags_json`, `fingerprint`
    -   TTL: `timestamp + INTERVAL 14 DAY`
-   Materialized views for aggregates (events per minute, p95, top fingerprints).
    

----------

### 2.5.2 Index Store (search/full-text)

**Options:** OpenSearch/Elasticsearch.  
**Indexes:** `events-YYYY.MM.DD` with ILM (hot/warm/delete), analyzers for `message`, `stack`, and filterable fields such as `tenant_id`, `project_id`, `level`, `fingerprint`.

----------

### 2.5.3 Cold Store (low-cost archive, 90–365+ days)

**Options:** S3/GCS → Parquet/JSONL, organized by prefixes:  
`s3://bucket/tenant_id=.../project_id=.../dt=YYYY-MM-DD/*.parquet`  
Queried via Trino/Athena/BigLake when needed.

----------

### 2.5.4 Metadata DB

**Options:** PostgreSQL.  
**Tables (minimum):**
-   `tenants(id, name, created_at, …)`
-   `projects(id, tenant_id, name, ingest_token_hash, quotas, …)`
-   `users(id, tenant_id, email, password_hash, …)`
-   `memberships(user_id, project_id, role)`
-   `alert_rules(id, project_id, filter, threshold, window, channel, enabled)`
-   `api_tokens(id, project_id, scopes, expires_at)`
-   `sourcemaps(id, project_id, release, file, url, storage_path)` (or managed in a separate service)

## 2.6 Alerting Service
**Purpose.** Evaluates alert rules and sends notifications.
**Input.**

-   Events from the Processor (via internal bus), either with precomputed metrics/counters by `fingerprint` or raw events with access to aggregates in the Hot Store.
    

**Logic.**
1.  Load active `alert_rules` for the given `project_id`.
2.  For each rule:
    -   Apply filters (env, level, service, fingerprint, tag).
    -   Compute the metric over the defined window (e.g., `> 10 errors / 5m`).
3.  If the trigger condition is met → create an `incident` and send to **channels**: Email (SES/SendGrid), Slack (webhook), Webhook.
4.  Deduplicate notifications (cooldown), auto-close incidents when the system normalizes.

**Resilience.** Retries for notification channels, DLQ for failed deliveries.


## 2.7 Query API

**Purpose.** Provides API for the dashboard and integrations; selects the appropriate storage layer.

**Technologies.** NestJS (GraphQL or REST), Redis cache.

**Query Planner (rules):**
-   “Recent X hours/days” + aggregations → **Hot Store** (ClickHouse SQL).
-   Full-text search on `message/stack` → **Index Store**.
-   Older ranges → **Cold Store** via Trino/Athena with pagination.
    
**Example Endpoints:**
-   `GET /events?project_id=&from=&to=&level=&fingerprint=&q=`
-   `GET /issues?project_id=&from=&to=&sort=events_24h`
-   `GET /live-tail?project_id=` (WebSocket, subscription to fresh events from Hot Store/stream-tap)
-   `GET /alerts` / `POST /alert-rules`

**Security.** JWT at user level (short-lived) + RBAC (validate `tenant_id`/`project_id`). For service integrations — service tokens with limited scopes.


## 2.8 Observability & DevOps (short)
-   **Kubernetes** deployments: `ingestion`, `processor`, `query-api`, `alerting`, `sourcemaps`.
-   **HPA** scaling by CPU/RPS/lag (for processor — based on queue lag).
-   **IaC**: Terraform (VPC, Kafka/SQS, S3, ClickHouse/OpenSearch, RDS).
-   **Monitoring**: Prometheus/Grafana (metrics), Loki (logs), OpenTelemetry (traces).
-   **SLOs**: Ingestion success ≥ 99.9%, Query p95 ≤ 1.5s, Processor lag < 30s.
-   **ILM/TTL**: automatic deletion of old indexes/partitions.


## 2.9 MVP vs PROD (quick start vs scaling up)

**MVP (simple start):**
-   Message Bus: **SQS**.
-   Hot+Index: **ClickHouse** (single DB; search via views/secondary index).
-   Cold: **S3 JSONL**.
-   Single processor worker.
-   No separate Source Maps Service — store maps directly in S3 and read on demand.
    
**PROD (scale):**
-   Message Bus: **Kafka** (partitions by `project_id`).
-   Index Store: **OpenSearch** with ILM.
-   Dedicated `processor`, `alerting`, and `sourcemaps` services.
-   Live tail with stream tap + separate clusters for ClickHouse/OpenSearch.


## Acceptance (minimum for this block)

-   Ingestion accepts batches, validates, applies limits, and enqueues.
-   Processor performs deduplication, fingerprinting, symbolication, sampling, and writes to Hot/Index/Cold.
-   Alerting works based on rules (at least one rule and one channel).
-   Query API returns recent events and supports search by message/stack.
-   Retention: TTL in Hot, ILM in Index, archival in Cold.

# 3. Web Dashboard (Frontend)


## 3.1 Goal and Scope of Responsibility

An interactive web client for engineers/analysts:
-   search and filter events (errors/logs),
-   view and manage **issues** (fingerprint groups),
-   metrics/graphs, **Live Tail**,    
-   configure alert rules, tokens, projects/users (RBAC).

All data access goes **through the Query API** (see section 2.7). No direct database connections.

**Figure 3 — Dashboard Interaction Flow (UI Components → Query API → Hot/Index/Cold)**

```mermaid 
flowchart LR
    %% Dashboard Functions
    Dashboard[Dashboard Web Client]
    
    %% Main functions
    Dashboard --> Search[Search & Filter Events]
    Dashboard --> Issues[Issues Management] 
    Dashboard --> Metrics[Metrics & Charts]
    Dashboard --> LiveTail[Live Tail]
    Dashboard --> Alerts[Alert Rules Config]
    Dashboard --> Settings[RBAC & Settings]
    
    %% API endpoints for each function
    Search --> SearchAPI["GET /events?query=...&filters=...
    GET /events/{id}
    POST /events/search"]
    
    Issues --> IssuesAPI["GET /issues?status=...
    GET /issues/{fingerprint}
    PATCH /issues/{id}
    POST /issues/{id}/ignore"]
    
    Metrics --> MetricsAPI["GET /metrics?timerange=...
    GET /stats/aggregates
    GET /events/histogram"]
    
    LiveTail --> TailAPI["WebSocket /events/stream
    GET /events/tail?filters=..."]
    
    Alerts --> AlertsAPI["GET /alerts/rules
    POST /alerts/rules
    PUT /alerts/rules/{id}
    DELETE /alerts/rules/{id}"]
    
    Settings --> SettingsAPI["GET /projects
    GET /users & POST /users
    GET /tokens & POST /tokens
    PUT /projects/{id}/settings"]
    
    %% All go through Query API
    QueryAPI[Query API]
    SearchAPI -.-> QueryAPI
    IssuesAPI -.-> QueryAPI
    MetricsAPI -.-> QueryAPI
    TailAPI -.-> QueryAPI
    AlertsAPI -.-> QueryAPI
    SettingsAPI -.-> QueryAPI
    
    QueryAPI --> Note["Жодних прямих<br/>підключень до баз!<br/>Все через Query API"]
    
    %% Styling
    classDef dashboard fill:#e3f2fd,stroke:#1976d2,stroke-width:3px
    classDef function fill:#fff3e0,stroke:#f57c00,stroke-width:2px
    classDef api fill:#f3e5f5,stroke:#7b1fa2,stroke-width:2px
    classDef gateway fill:#e8f5e8,stroke:#388e3c,stroke-width:3px
    classDef note fill:#ffebee,stroke:#d32f2f,stroke-width:2px
    
    class Dashboard dashboard
    class Search,Issues,Metrics,LiveTail,Alerts,Settings function
    class SearchAPI,IssuesAPI,MetricsAPI,TailAPI,AlertsAPI,SettingsAPI api
    class QueryAPI gateway
    class Note note
```


## 3.2 Architectural Components (Client)

-   **Next.js (React, App Router)** — SSR/SSG for fast TTFB and SEO.
-   **State/Data**: **React Query** (SWR also possible), request caching, error rendering/retries.
-   **UI Kit**: shadcn/ui or MUI; **Recharts** for charts.
-   **WebSocket**: Live Tail (subscription to real-time event stream).
-   **Auth**: OAuth/email-password → **short-lived JWT** (+ refresh), stored in httpOnly cookies.
-   **RBAC**: client-side role checks (for rendering) + **server-side** enforcement at Query API.
-   **Routing**: Next.js nested routes; role-based route guards.
-   **i18n**: next-intl/lingui (minimum EN/UK).
-   **Error boundaries**: at page/widget level.



## 3.3 Main Pages / Modules

### 1) **Events (Search & Explore)**

-   Filters: `project`, `env`, `level`, `time range`, `service`, `fingerprint`, `tags`, full-text `q`.
-   Events table (list virtualization, infinite scroll).
-   Event detail view: stacktrace (symbolicated), context (request, user, tags), raw JSON.
    
-   **API:**
    -   `GET /events?project_id=&from=&to=&level=&fingerprint=&q=&page=`
    -   `GET /events/:event_id`

----------

### 2) **Issues (Fingerprint Groups)**

-   Issues list: last_seen, count (1h/24h/7d), trend, release.
-   Issue detail: attached events, chart, status (open/resolved/ignored), assignee, comments.
    
-   **API:**
    
    -   `GET /issues?project_id=&from=&to=&sort=events_24h`
    -   `GET /issues/:id` + `PATCH /issues/:id` (status/assignee)
       
----------

### 3) **Dashboards / Metrics**

-   Charts: events per minute, top fingerprints, p50/p95 latency (optional).
-   Saved views/presets per project.
    
-   **API:**
    -   `GET /metrics/overview?project_id=&from=&to=` 
    -   `GET /metrics/top-fingerprints?project_id=&from=&to=`
       
----------

### 4) **Live Tail**

-   Real-time stream of new events with filters (env, level, service).
-   WebSocket: `GET /live-tail?project_id=&filter=...` (token required). 
-   Pause/resume, dropped events counters.
   
----------

### 5) **Alerts**

-   Rules list: filter + condition (threshold/window), channels (Email/Slack/Webhook), status, cooldown.
-   Create/edit rules, test trigger.
-   Incidents list (active/resolved) with timeline.
    
-   **API:**
    -   `GET /alert-rules?project_id=`
    -   `POST /alert-rules`, `PATCH /alert-rules/:id`
    -   `GET /incidents?project_id=`
        

----------

### 6) **Settings**

-   **Project**: ingest token(s) (masked), quotas, retention (read-only), source maps upload link.
-   **Members & Roles**: user management, roles (Owner/Admin/Viewer).
-   **Tokens**: service tokens with scopes (read:events, read:issues, write:alerts…).
-   **API:**
    -   `GET /projects/:id`
    -   `GET /members?project_id=`, `POST /members`
    -   `GET /api-tokens?project_id=`, `POST /api-tokens`
----------

## 3.4 Data Flow (Dashboard ↔ Query API ↔ Storage)


**How it works:**
-   The Dashboard (Next.js) always communicates **only with the Query API**.
-   The **Query API** decides which storage layer to query:
    -   **Hot Store (ClickHouse)** — for recent events and fast aggregates.
    -   **Index Store (OpenSearch)** — for full-text search (message, stack).
    -   **Cold Store (S3/Parquet)** — for historical/archived data (months/years).
        
-   For the user this is transparent: the UI sends a request with parameters (`from`, `to`, `filters`), and the Query API selects the optimal data source.
    

**Why this approach:**
-   The UI does not need knowledge of internal schemas and has no direct database access.
-   This makes it possible to swap backend technologies (e.g., ClickHouse → BigQuery) without frontend changes.
-   The Query API serves as the single **read gateway**: it handles optimization, caching, and aggregations.

## 3.5 Security & Access (Frontend Concerns)

-   **Auth**: login → short-lived JWT stored in httpOnly cookie, CSRF protection (double submit token/Origin check).
-   **RBAC**: UI hides unavailable actions, **but critically**: backend enforces checks on `tenant_id/project_id/role`.
-   **Secrets**: ingest tokens are **never** shown in full; only masked + “revoke/rotate”.
-   **PII mode**: user can enable “hide PII” (masked in UI). 
-   **Rate-limit UX**: clear 429 errors (hint: try later/narrow filters).
   
----------

## 3.6 Performance & UX

-   **SSR/Streaming** for initial pages (Events/Issues) → fast TTFB.
-   **React Query**: cache by parameter key, background refresh, cancel requests on navigation.
-   **List virtualization** (react-virtualized) for thousands of rows.
-   **Pagination**:
    -   Search (Index Store) — `search_after` (stable against reordering).
    -   Hot Store — cursor-based (`ts,event_id`).
-   **Debounce** filters/search (300–500ms).
-   **Skeletons/empty states** + clear error states (retry option).
    

----------

## 3.7 Technologies (Recommended Stack)

-   **Next.js (14+) + React 18**, TypeScript.
-   **React Query** (SWR possible).
-   **shadcn/ui** or **MUI**, **lucide-react** for icons.
-   **Recharts** for charts; **monaco-editor** for JSON/stack viewing (read-only).
-   **Zod** for form validation (alert rules, members).
-   **Socket.IO** or native WebSocket client for Live Tail.
-   **MSW** for mocks in dev/storybook.
-   **Playwright** for e2e, **Jest/RTL** for unit/UI tests.
    

----------

## 3.8 Observability of the Frontend Itself

-   **Web vitals** (LCP/FID/CLS) → reported as events into our own ingestion (dogfooding).
-   **Frontend error reporter** (same SDK) → separate `project_id=f_dashboard`.
-   **Feature flags** (Unleash/GrowthBook) — control experiments without redeploys.

----------

## 3.9 Non-Functional Requirements

-   **Internationalization (i18n)**: EN/UK, timezone-aware dates, localized numbers.
-   **Continuity**: PWA mechanics for reconnection in Live Tail.
-   **Content security**: CSP, `rel=noopener`, sanitize stack/message before rendering.
    

----------

## 3.10 Acceptance (minimum for this block)
-   Events displayed with filters and pagination; detailed event card opens.
-   Issues: list with trends, status/assignee changes.
-   Live Tail: subscription, filters, start/stop, real-time events visible.
-   Alerts: CRUD rules + test trigger, incident display.
-   Settings: token view/rotation, member management (RBAC).
-   All requests go through Query API; handle 401/403/429/5xx with user-friendly UX.


# 4. Traceability to Requirements

## Requirements-to-Architecture Documentation Mapping Table

| № | Functional Requirement | System Components | Implementation in Documentation |
|---|------------------------|-------------------|--------------------------------|
| **1** | **Client SDK Integration** Integration into applications for log collection and transmission | Frontend SDK, Backend SDK, Custom Exporter | **Section 1 (Client SDK)** OpenTelemetry packages, batching/retries/PII handling, Data Protocol |
| **2** | **API Backend Processing** Log ingestion, processing and storage | Ingestion API, Message Bus, Processor, Storage | **Section 2 (Backend Platform)** Full processing pipeline: ingestion - delivery - processing - storage |
| **3** | **Web Dashboard Interface** Log viewing, searching and analysis | Search Engine, Analytics, UI Components | **Section 3 (Dashboard)** Events (search/filters), Issues (grouping), Metrics/Graphs, Live Tail, Settings |
| **4** | **Real-time Alerting** Email notifications for critical errors | Alert Engine, Notification Service, Rule Manager | **Section 2.6 (Alerting Service)** Rules and triggers, Email (mandatory), Slack/Webhook (optional) |
| **5** | **DevOps & Scalability** Scalability, monitoring, storage optimization | Kubernetes, Monitoring Stack, Storage Optimization | **Section 2.8 (Observability & DevOps)** Autoscaling, Terraform IaC, Prometheus/Grafana/Loki, retention policies |

---

## Additional Improvements

### Visual Elements:
- **Complete Coverage**: all functional requirements have corresponding sections in documentation
- **Bidirectional Mapping**: each documentation section covers specific requirements
- **Structured Presentation**: logical grouping by system components

### Recommendations:
1. **Add Links**: include direct links to documentation sections
2. **Versioning**: specify component versions for change tracking  
3. **Implementation Status**: add status column (Planned/In Progress/Done)
4. **Priorities**: mark critical requirements (High/Medium/Low)


# 5. Traceability

# Tasks Implementation Table

## Architecture Documentation Coverage

| № | Task | Implementation in Documentation |
|---|------|--------------------------------|
| **1** | **Describe the application architecture** (SDK, Backend, Database, Web Dashboard, DevOps) | **Sections 1-3**: SDK (Section 1), Backend Platform (Section 2), Storage layer (Section 2.5), Web Dashboard (Section 3), DevOps/Observability (Section 2.8) |
| **2** | **Justify your choice of technologies** (why they are suitable for this project) | Each subsection provides technologies with justification: SDK: OpenTelemetry (industry standard, cross-platform), Backend: NestJS (modular, TypeScript), Kafka/SQS (scalable messaging), ClickHouse (fast analytics), OpenSearch (full-text), S3 (cheap archive), PostgreSQL (metadata), Frontend: Next.js (SSR + React ecosystem), Recharts, shadcn/ui, DevOps: Kubernetes, Terraform, Prometheus/Grafana (scalability & monitoring) |
| **3** | **Explain key decisions** (real-time processing, log retention policies, API rate limits, security, DevOps processes) | Real-time processing: Processor + Alerts service (WebSocket Live Tail, near real-time alerts), Retention: Hot store (7-30d), Index store (ILM 30d), Cold store (archive 90-365d+), Rate limits: token-bucket per project_id in Ingestion API, Security: TLS, ingest-only tokens (hash), RBAC, PII scrub on client, DevOps: k8s autoscaling, IaC (Terraform), monitoring (Prometheus/Grafana), logging (Loki) |

---

## Task Completion Overview

### Architecture Coverage:
- **Complete System Design**: full stack coverage from client SDKs to DevOps infrastructure
- **Technology Stack Justification**: detailed reasoning for each technology choice
- **Architectural Decisions**: comprehensive explanation of key design decisions

### Documentation Quality:
1. **Structured Approach**: logical flow from client to backend to frontend
2. **Technical Depth**: detailed implementation specifics for each component
3. **Decision Rationale**: clear justification for technology and design choices
4. **Operational Readiness**: DevOps and monitoring considerations included


# 6. Additional Task: Developer Questions for the Platform Owner


Here’s a polished English version of your developer questions section — clear and professional, while keeping your structure intact:

----------

## Additional Task: Developer Questions for the Platform Owner

As a developer, I’ve prepared a set of key questions to clarify platform requirements and the owner’s expectations:

1.  **Traffic & Scale**
    -   What is the expected load at launch (RPS from SDK events)?
    -   What is the target production scale (hundreds of thousands vs. millions of events per day)?
        
2.  **Data Retention & Storage**
    -   What is the retention period for Hot Store (7, 14, 30 days)?
    -   What are the policies for Index Store and Cold Store (90 days, 1 year, longer)?
        
3.  **Alerts & Notifications**
    -   Which notification channels are must-have: Email only, or also Slack/Webhook/PagerDuty?
    -   What types of alert rules are important (e.g., “10 errors/5min” vs. more complex correlations)?
        
4.  **SDK Coverage**
    -   Is it sufficient to start with Web + Node.js SDK, or are iOS/Android/Python/Go also required from the start?
    -   Which SDK features are critical: errors only, or also performance metrics (APM, traces)?
    -   Should mobile SDKs support offline-cache immediately?
        
5.  **Dashboard & UX**
    -   What are the key user scenarios expected on the dashboard: event search, metrics, live-tail, alerts?
    -   Is a custom dashboard builder (drag’n’drop charts) required, or are fixed views sufficient?
    -   What are the requirements for i18n (languages, time zones, date/number formats)?
        
6.  **DevOps & Deployment**
    -   Where is the platform expected to be hosted: AWS, GCP, Azure, or on-premises?
    -   Is Helm chart/Terraform support needed for client self-deployment?
    -   What are the monitoring requirements (metrics, logs, alerts), and should this integrate with the client’s existing stack?
       
----------


