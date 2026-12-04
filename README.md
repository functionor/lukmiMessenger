# Lukmi Messaging Service Backend (v1 Hardened)

Production-hardened Go backend microservice for the **Lukmi Messaging Service**.

The Messaging Service is an internal service located behind the Public API Gateway. It owns conversations, members, messages, message delivery states, read receipts, WebSocket real-time delivery across instances, and asynchronous event publishing.

---

## 1. Architecture & Service Boundaries

```text
Flutter App
     │
     │ HTTPS / WebSocket
     ▼
Public API Gateway
     │
     ├── X-Gateway-Secret / Bearer JWT
     ▼
Messaging Service
     │
     ├── PostgreSQL (APP_DATABASE_URL - lukmi_app runtime role)
     ├── Redis (Transient Presence & Cross-Node WS Events)
     └── Kafka/Redpanda (Messaging Domain Events)
```

The historical gateway-secret label in the diagram is not accepted as identity
proof. Gateway requests use `X-Gateway-Assertion` (a short-lived RS256 JWT);
production rejects the development-only `GATEWAY_SECRET` setting.

### Critical Boundaries
- **Resource Ownership**: Shared content (`POST_SHARE`, `PROFILE_SHARE`, `STORY_SHARE`) stores only the resource `reference_id`. The Messaging Service never queries Content, User, or Story services. Clients fetch full resources directly via the API Gateway.
- **Media**: Messages with media reference `media_id`. Binary media storage is owned by Media Service / Cloudflare R2.
- **E2EE**: Accepts client-encrypted `ciphertext` without performing server-side decryption or key management.
- **Push Notifications**: Push notifications (FCM/APNs) are owned by the Notification Service, which consumes asynchronous events (`MESSAGE_SENT`, `MESSAGE_READ`, `MESSAGE_DELETED`) published to Kafka/Redpanda.

---

## 2. Security & Authentication Contract

### API Gateway Trust Contract
In production, requests forwarded by the API Gateway must supply an
`X-Gateway-Assertion` JWT signed with the gateway's private RSA key. The
messaging service verifies it with the PEM-encoded `GATEWAY_PUBLIC_KEY`. The
assertion must
contain a short-lived `sub`, `iss` equal to `GATEWAY_ISSUER`, and `aud` equal
to `JWT_AUDIENCE`, plus a required `exp` claim. RS256 is required in
production. Development and test environments may use the explicitly
temporary `GATEWAY_SECRET` HMAC compatibility path.
Client-supplied `X-User-ID` and `X-Gateway-Secret` headers are rejected and are
never used as identity proof. Query-string JWTs are accepted only for the
WebSocket endpoint in development and test environments; HTTP APIs require
`Authorization: Bearer`.

Direct client connections supplying a JWT bearer token are authenticated using HMAC (`HS256` pinned) with required claim checks (`sub` / `user_id`, `exp`, `iss` matching `JWT_ISSUER`, `aud` matching `JWT_AUDIENCE`).

Unauthenticated requests, forged headers, or invalid tokens return `401 Unauthorized`.

---

## 3. Database Schema Ownership & Outbox Pattern

The central database schema is owned by:
`https://github.com/functionor/lukmi_database`

The service connects using `APP_DATABASE_URL` with runtime credentials (`lukmi_app`). **Runtime DDL auto-migrations are disabled.**

### Required Migrations for `lukmi-database`
- `migrations/000001_init_messaging_schema.up.sql`: Conversations, members, messages, and read receipt tables.
- `migrations/000002_add_outbox_events.up.sql`: Transactional outbox table (`outbox_events`) for reliable event delivery.

### Transactional Outbox Worker
When messages, read receipts, or soft-deletions are written, an `outbox_events` record is created inside the same PostgreSQL database transaction. An asynchronous background `OutboxProcessor` atomically claims pending events with a lease lock (`FOR UPDATE SKIP LOCKED`) and publishes them to Kafka/Redpanda.

Outbox and Kafka delivery are **at least once**. A process can publish an event
successfully and fail before recording its acknowledgement, so downstream
consumers must make side effects idempotent using the stable event ID. The
consumer's durable deduplication marker prevents replay after a completed
handler, but it cannot make arbitrary external side effects atomic with that
marker.

---

## 4. Keyset Pagination

- **Messages Pagination**: Uses compound keyset cursor `(created_at, message_id)`.
- **Conversations Pagination**: Uses compound keyset cursor `(updated_at, conversation_id)`.
- API endpoints return `next_cursor` strings. Invalid or malformed cursor strings return `400 Bad Request`.

---

## 5. Configuration & Environment Variables

| Variable | Description | Production Requirement |
| :--- | :--- | :--- |
| `ENV` | Environment mode (`development`, `test`, `production`) | Required |
| `PORT` | Listening HTTP port | Default: `8080` |
| `APP_DATABASE_URL` | PostgreSQL runtime database URL (`lukmi_app` user) | Required in production |
| `REDIS_URL` | Redis URL for presence and cross-node WS fan-out | Required in production |
| `ALLOW_DEGRADED_REDIS` | Set `true` to allow single-instance running if Redis is down | Default: `false` |
| `REDPANDA_BROKERS` | Kafka/Redpanda broker addresses | Required in production |
| `KAFKA_TOPIC` | Event topic name | Default: `messaging.events` |
| `JWT_SECRET` | Secret key for JWT verification | Required (min 32 chars) |
| `JWT_ISSUER` | Expected JWT issuer claim | Default: `lukmi-auth` |
| `JWT_AUDIENCE` | Expected JWT audience claim | Default: `lukmi-messaging` |
| `GATEWAY_ISSUER` | Expected issuer for signed gateway assertions | Default: `lukmi-gateway` |
| `GATEWAY_PUBLIC_KEY` | PEM-encoded RSA public key used to verify gateway assertions | Required in production |
| `GATEWAY_SECRET` | Development/test-only HMAC compatibility key | Never use in production |
| `METRICS_BEARER_TOKEN` | Dedicated bearer credential for `/metrics` | Required in production (minimum 32 characters) |
| `ALLOWED_ORIGINS` | Comma-separated allowed WebSocket origins | Required in production |
| `RATE_LIMIT_IP_PER_MINUTE` | Request limit per direct peer IP address | Default: `600` |
| `RATE_LIMIT_USER_PER_MINUTE` | Request limit per authenticated user | Default: `1200` |
| `KAFKA_TLS_ENABLED` | Enables TLS for Kafka/Redpanda transport | Required in production |
| `KAFKA_SASL_MECHANISM` | Optional Kafka SASL mechanism (`plain`) | Required with SASL credentials |
| `KAFKA_SASL_USERNAME` / `KAFKA_SASL_PASSWORD` | Kafka SASL credentials | Never log or commit |
| `KAFKA_TLS_CA_CERT` / `REDIS_TLS_CA_CERT` | Optional PEM CA bundle paths for private service certificates | Optional |
| `KAFKA_CONSUMER_RETRY_ATTEMPTS` | Maximum attempts for a Kafka event handler | Default: `5` |
| `KAFKA_CONSUMER_RETRY_BASE_MS` | Exponential retry base delay for Kafka event handlers | Default: `250` |
| `OUTBOX_POLL_INTERVAL_MS` | Outbox poll period | Default: `500` |
| `OUTBOX_LEASE_SECONDS` | Claim lease; must exceed the configured retry budget | Default: `120` |
| `OUTBOX_BATCH_SIZE` | Maximum events claimed per batch | Default: `1` |
| `OUTBOX_MAX_ATTEMPTS` | Maximum publish attempts per event | Default: `5` (maximum `10`) |
| `OUTBOX_RETRY_BASE_MS` | Exponential retry base delay | Default: `100` |

Production PostgreSQL URLs must use `sslmode=verify-full`; Redis URLs must use
`rediss://`. In production, `/metrics` requires the dedicated
`Authorization: Bearer <METRICS_BEARER_TOKEN>` credential; it is not covered by
the application-user authentication token. The endpoint exposes low-cardinality
outbox worker counters and database gauges in Prometheus text format and does
not include payloads or user data. Keep it behind network controls as well,
and provision the bearer token through the deployment secret manager.
Production Kafka requires TLS; SASL/PLAIN credentials are supported only over
TLS. Production gateway authentication requires `GATEWAY_PUBLIC_KEY`; the
development-only `GATEWAY_SECRET` compatibility key is rejected in production.
API requests are additionally limited per direct peer IP and authenticated
user. These counters are process-local and do not replace gateway/WAF limits;
when traffic passes through a shared proxy, tune the IP limit for that proxy
and retain upstream per-client limits.

When a WebSocket client's outbound buffer is full, the service disconnects that
client instead of silently dropping and continuing. Clients should reconnect
and synchronize persisted messages through the REST history endpoints after a
disconnect. WebSocket delivery is still not an exactly-once or durable stream.

CI starts PostgreSQL, Redis, and Redpanda and runs connectivity smoke tests
against all three. These tests exercise service connections and basic commands,
but do not apply or validate the externally owned `lukmi_database` migrations,
or prove production TLS/SASL credentials and deployment topology. Those still
require an environment with the actual secrets, certificates, and schema.

---

## 6. Build & Test Commands

```sh
# Run unit and integration tests
go test -count=1 ./...

# Run tests with race detector
go test -race ./...

# Static analysis
go vet ./...

# Format check
gofmt -s -w .

# Build server binary
go build -o bin/messaging-service ./cmd/server
```
