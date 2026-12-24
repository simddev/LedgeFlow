# LedgeFlow

[![CI](https://github.com/simddev/LedgeFlow/actions/workflows/ci.yml/badge.svg)](https://github.com/simddev/LedgeFlow/actions/workflows/ci.yml)

Event-sourced financial ledger implementing CQRS with Kafka Streams. Account state is
derived entirely from an immutable Kafka event log; PostgreSQL serves as a rebuildable
read model for it, never the source of truth. User logins are the one thing kept only in PostgreSQL.

```mermaid
flowchart TD
    Client(["Client"])

    subgraph app["Spring Boot"]
        API["REST API"]
        Consumer["Event Consumer"]
        Streams["Kafka Streams"]
    end

    subgraph kafka["Kafka"]
        Events[("account.events")]
        Alerts[("account.alerts")]
    end

    PG[("PostgreSQL")]

    subgraph obs["Observability"]
        Prom["Prometheus"]
        Graf["Grafana"]
    end

    Client -->|HTTP / JWT| API
    API -->|write path| Events
    Events -->|async| Consumer
    Consumer -->|update read model| PG
    API -->|read path| PG
    Events -->|KTable aggregation| Streams
    Streams -->|anomaly routing| Alerts
    Prom -.->|scrape| API
    Prom -.-> Graf
```

## Getting started

```bash
docker compose up --build
```

The stack starts with demo values for its two secrets, and the app logs a warning at startup for each one still in use. Outside a local demo, set both when starting it:

- `JWT_SECRET`: the key that signs login tokens, 64 hex characters, for example from `openssl rand -hex 32`. The default comes from public JWT tutorials, so anyone could sign tokens with it.
- `ADMIN_PASSWORD`: the password of the `admin` user, applied when that user is first created.

```bash
JWT_SECRET=$(openssl rand -hex 32) ADMIN_PASSWORD=change-me docker compose up --build
```

`docker compose down` stops the stack and keeps its data; `docker compose down -v` also deletes the database and the event log, to start over.

To run the test suite (requires Docker for Testcontainers):

```bash
./mvnw verify
```

| Service    | URL                          |
|------------|------------------------------|
| API        | http://localhost:8080        |
| Prometheus | http://localhost:9090        |
| Grafana    | http://localhost:3000        |

Grafana credentials: `admin` / `admin`. The LedgeFlow dashboard loads automatically.

![LedgeFlow Grafana dashboard showing transaction rate, amount percentiles, anomaly alerts and JVM metrics](docs/grafana-dashboard.png)

### Quick API walkthrough

```bash
# Register and get a JWT (on later runs, call /auth/login with the same body)
TOKEN=$(curl -s -X POST http://localhost:8080/auth/register \
  -H "Content-Type: application/json" \
  -d '{"username":"alice","password":"supersecret"}' | jq -r '.token')

# Create an account
ACCOUNT=$(curl -s -X POST http://localhost:8080/accounts \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"currency":"EUR"}')

ID=$(echo $ACCOUNT | grep -o '"id":"[^"]*"' | cut -d'"' -f4)

# Deposit
curl -s -X POST http://localhost:8080/accounts/$ID/deposit \
  -H "Authorization: Bearer $TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"amount":100.00,"currency":"EUR"}'

# Check balance (give the event consumer a moment to process)
sleep 1
curl -s http://localhost:8080/accounts/$ID \
  -H "Authorization: Bearer $TOKEN"

# Rebuild the entire read model from the Kafka event log (admin only)
ADMIN_TOKEN=$(curl -s -X POST http://localhost:8080/auth/login \
  -H "Content-Type: application/json" \
  -d '{"username":"admin","password":"admin"}' | jq -r '.token')

curl -s -X POST http://localhost:8080/admin/rebuild \
  -H "Authorization: Bearer $ADMIN_TOKEN"
```

## Stack

- Java 21 · Spring Boot 4
- Apache Kafka · Kafka Streams
- PostgreSQL 16 · Flyway
- Spring Security · JWT
- Micrometer · Prometheus
- Micrometer Tracing
- Testcontainers · Docker Compose

## Features

- REST API: accounts, deposit, withdrawal, transfer, transaction history
- Error responses: RFC 9457 problem details (`application/problem+json`) with the matching status, such as `400` for invalid input or an unknown sort field, `404` for an unknown URL, and `405` or `415` for an unsupported method or content type; only unexpected errors answer `500`
- JWT authentication: register, login, role-based access; role stored as JWT claim, enforced by Spring Security; account operations restricted to the account owner
- Kafka producer: every write publishes a typed event to `account.events` and answers only after Kafka confirms it; if Kafka does not, the request fails with `503` and leaves the database unchanged
- Event consumer: reads Kafka, updates PostgreSQL read model with idempotency
- Kafka Streams topology: KTable balance aggregation (transfer events fan-out to both accounts), threshold-based large-transaction alerts routed to `account.alerts`; the `balance-store` state store could serve balance reads through interactive queries if the read model is ever removed
- Admin rebuild endpoint: deletes the entire read model and replays Kafka from offset 0 in one transaction, so a failed rebuild changes nothing
- Micrometer metrics exposed at `/actuator/prometheus`
- Micrometer Tracing: 100% sampling, W3C trace context propagated through Kafka producer and consumer headers; trace IDs are visible in logs; the OTLP exporter is included, so sending traces to Tempo or any other OTLP backend is a configuration-only change
- Testcontainers integration tests: deposit, withdrawal, transfer, idempotency, concurrent withdrawals, an unconfirmed Kafka publish, unlimited event retention, and admin rebuild (including rollback on a corrupt event) verified end-to-end against real Kafka and PostgreSQL
- Flyway versioned migrations: seven migrations, four tables (`accounts`, `transactions`, `processed_events`, `users`)
- Docker Compose: `docker compose up --build` starts the full stack: app, Kafka, PostgreSQL, Prometheus, Grafana

## Design decisions and trade-offs

**Write-path consistency boundary**

The write path (`deposit`, `withdraw`, `transfer`) reads the current balance from the PostgreSQL read model, validates it in memory, then publishes an event to Kafka. The Kafka Streams KTable computes a second balance from the log, but it is not queried on the write path.

This creates a TOCTOU race whose exploitable window is the entire produce-to-projection latency (the time between publishing an event and the consumer committing the resulting balance update to PostgreSQL), typically tens to hundreds of milliseconds. Within that window, any number of requests fired sequentially, not just concurrently, can all pass the same stale balance check and publish events, driving the account arbitrarily negative without requiring two requests to overlap in time.

`withdraw()` and `transfer()` include a partial mitigation: they bump the `@Version` column on the account row and flush it to the database (`saveAndFlush`) before publishing, so of two truly concurrent requests (arriving at the same instant), only one passes the version check; the other receives HTTP 409 before its event is published and can retry. An integration test forces this interleaving by holding the row lock. This does not close the sequential window described above. Closing it requires a balance that the check reads and updates in the same transaction, so that every accepted command lowers the balance the next check sees. Making the database write and the publish atomic, with an outbox or Kafka transactions, does not do that on its own: the check would still read a balance that lags behind the log.

In production this would be resolved with a command-side balance that is authoritative on the write path: each command locks the account row, checks the balance, updates it and writes the event to an outbox table, all in one transaction, and a relay then publishes the outbox to Kafka. The outbox keeps the log in step with that balance.

Two alternatives that look similar do not close the window. An outbox on its own keeps checking the projected balance. Interactive queries on `balance-store` read the KTable, which also lags behind the log: Kafka Streams updates it only after the event has been written and consumed.

The current approach limits the race window and surfaces conflicts as retryable 409 responses rather than silent overwrites.

**Publishing and Kafka outages**

Every write waits until Kafka confirms its event before it answers, so a `201` or `202` means the event is in the log. The producer gives up after 10 seconds (`delivery.timeout.ms`, default 2 minutes), and `send()` waits at most 5 seconds for broker metadata (`max.block.ms`, default 60 seconds), so during an outage a request fails with `503 Service Unavailable` within seconds instead of hanging. A failed publish leaves the database as it was: `withdraw` and `transfer` publish inside their transaction, which rolls back, and `createAccount` deletes the account row it had just saved, because a rebuild would drop an account whose `AccountCreated` event is missing. An integration test simulates an unconfirmed publish and checks for the `503` and the unchanged database. Publishing inside the transaction would race the projection without the consumer's row lock, described below.

When Kafka does not answer in time, the app cannot tell an event that was never written from one that is still on its way, so a `503` means "not confirmed" rather than "not applied": in a test that cut Kafka off the network, a deposit answered with `503` was still written once the network came back. A client should therefore check the account before retrying. Production systems close this gap with idempotency keys, so that a retried request cannot apply twice, or with the outbox pattern above. Waiting also costs each write about 7 ms in a local test (15 ms instead of 8 ms per deposit, mostly the producer's 5 ms batching delay, `linger.ms`), and a withdrawal keeps its account row locked until Kafka answers.

**Per-account authorization**

All account and admin endpoints require a JWT, and the rebuild endpoint also requires the `ADMIN` role. Account access is checked per owner: a new account always belongs to the authenticated caller (the request body cannot name a different owner), and viewing an account or its history, depositing, withdrawing and transferring all return `403 Forbidden` to any other user. Paying another user is a transfer from your own account.

**Event consumer error handling**

The consumer reads account rows with a row lock (`SELECT ... FOR UPDATE`): `withdraw` and `transfer` publish their event before their version bump commits, so a projection that arrives first waits for that commit instead of reading the old version and failing the version check. If the consumer cannot find an account row, it throws a `RuntimeException` so the `@KafkaListener` error handler retries rather than silently skipping the event. A `DefaultErrorHandler` is configured with a fixed back-off (3 retries, 1 s apart); after exhausting retries the record is forwarded to `account.events.DLT` via a `DeadLetterPublishingRecoverer`, keeping the main partition moving and making failures operationally visible.

**Large-transaction alert threshold**

The Kafka Streams topology flags any transaction exceeding 10,000 as a large-transaction alert, regardless of currency. The threshold is a fixed nominal value; in a multi-currency system a proper implementation would normalise amounts to a base currency before comparing. This is documented as a known simplification.

**PostgreSQL as rebuildable read model**

Accounts and transactions in PostgreSQL can be reconstructed by replaying Kafka from offset 0. The `POST /admin/rebuild` endpoint demonstrates this: it deletes every account, transaction and processed-event row, then replays the full event log. Kafka is their source of truth; PostgreSQL is a queryable cache.

Users are not in the event log. Registration writes them only to PostgreSQL, so their password hashes never go into a log that is kept forever, and a rebuild leaves the `users` table as it is. Every account references its owner in that table (migration V7), so a rebuild into an empty database, for example after the PostgreSQL volume is lost, fails at the first `AccountCreated`, because no account can be saved without its owner, and rolls back. Recovering from that needs the users restored from a database backup before the rebuild.

Account creation also writes to PostgreSQL first: `createAccount` saves the row before publishing the event, so the row exists immediately on the normal path; on rebuild the `AccountCreated` event recreates it, and if Kafka does not confirm that event, `createAccount` deletes the row again. Dates come from each event's own timestamp rather than the time it is processed, and each transaction's ID is derived from its event, so a rebuild keeps every date and transaction ID unchanged.

Replaying only works if Kafka still holds every event. `account.events` is therefore created with unlimited retention (`retention.ms=-1`) instead of the broker default of 7 days, and Kafka keeps its data in a Docker volume, as PostgreSQL does, so restarting the stack keeps the two in step. The topic also has exactly one partition: Kafka keeps order only within a partition, and events are keyed by account, so with several partitions a rebuild could replay a transfer before the `AccountCreated` of its destination account. One partition also means one consumer thread, which is plenty here. The Kafka Streams balance store has a volume of its own, so a recreated app container reuses it instead of restoring it from its changelog topic. Its consumer is also a static member of its group: `docker-compose.yml` gives it a fixed `group.instance.id`, so a recreated container takes its tasks back at once instead of waiting about 45 seconds for the old member's session to time out. A second app instance would need an ID of its own.

The wipe and the replay run in one database transaction. If any event cannot be projected, the whole rebuild rolls back, the read model stays exactly as it was, and the error names the event's partition and offset. Each event's rows are written before the next event is replayed, so this also holds when a database constraint rejects them, such as the owner foreign key above. Until the rebuild commits, readers keep seeing the old data. The trade-off is one long transaction, during which writes to existing accounts wait. With a large event log, a production system would instead build the new read model in separate tables and switch over at the end.

---

MIT License. 
Author: Simon D. · [github.com/simddev](https://github.com/simddev)
Contact: simon.d.dev@proton.me
