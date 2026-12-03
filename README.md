# payment-reconciliation-service

[![CI](https://github.com/GITHUB_USERNAME/payment-reconciliation-service/actions/workflows/ci.yml/badge.svg)](https://github.com/GITHUB_USERNAME/payment-reconciliation-service/actions/workflows/ci.yml)

An event-driven payment reconciliation pipeline on **SQS + DynamoDB** that stays correct when messages are
**duplicated**, **retried**, and **processed by several consumers at once**.

Payments arrive on a queue and are applied to invoices. SQS delivers *at least once*, so the same payment can
arrive twice; several consumer threads can update the same invoice at the same moment; and some messages
fail. This service handles all three: each payment changes an invoice **exactly once**, no concurrent update is
lost, and messages that keep failing land in a dead-letter queue, from which they can be replayed safely.

Java 17 · Spring Boot 3 · AWS SDK v2 · Amazon SQS · Amazon DynamoDB · LocalStack · Testcontainers · Docker

## Architecture

```mermaid
flowchart LR
    C[Client] -->|POST /payments| API[REST API]
    API -->|SendMessage| Q[(SQS<br/>payment-events)]
    Q -->|long poll| W[Consumer threads x N]
    W -->|TransactWriteItems| DB[(DynamoDB<br/>invoices +<br/>processed-events)]
    Q -.->|after 3 failed receives| DLQ[(SQS<br/>payment-events-dlq)]
    DLQ -.->|POST /admin/dlq/redrive| Q
```

1. `POST /payments` validates the request and puts a `PaymentEvent` on the queue (returns `202 Accepted`).
2. N consumer threads long-poll the queue. For each message they run one DynamoDB transaction (below).
3. A message is **deleted only after it was applied or recognised as a duplicate**. If processing throws, the
   message stays on the queue, SQS redelivers it after the visibility timeout, and after 3 failed receives the
   queue's redrive policy moves it to the DLQ.
4. `POST /admin/dlq/redrive` moves dead-lettered messages back to the main queue once the cause is fixed.

## Run it

Needs Docker. No AWS account: LocalStack emulates SQS and DynamoDB.

```bash
docker compose up --build
./scripts/demo.sh        # in a second terminal
```

The demo creates an invoice, sends the same payment 3 times, fires 14 payments at once, sends a payment for an
invoice that does not exist yet, waits for it to be dead-lettered, fixes it, and redrives it. At the end,
`GET /stats` should show 18 published, 16 applied, 2 duplicates dropped, at least 3 failed attempts, 1 redriven
and an empty DLQ. `versionConflicts` varies from run to run: it counts how often two consumers raced for the
same invoice.

To watch retries, start with a failure rate: `APP_FAILURE_RATE=0.3 docker compose up --build`.

## Design decisions

### Idempotency: an event ledger, written in the same transaction as the invoice

SQS standard queues deliver at least once, and clients retry. So every payment carries an `eventId`, and
applying it is one DynamoDB `TransactWriteItems` call with two writes:

| # | Write | Condition | If the condition fails |
|---|---|---|---|
| 1 | Put `eventId` into `processed-events` | `attribute_not_exists(eventId)` | Already applied: drop it as a duplicate |
| 2 | Update the invoice's `amountPaid`, `status`, `version` | `version = :expected` | Someone else updated it first: re-read, retry |

Both writes succeed or neither does. That rules out the two classic bugs of "check, then write" designs: an
event recorded but never applied (crash between the writes), and an event applied twice (two consumers both
passing the check). The result is effectively-once processing on top of at-least-once delivery, without FIFO
queues or distributed locks.

### Concurrency: optimistic locking with a version number

Every invoice has a `version`. A consumer reads the invoice (strongly consistent read), computes the new total,
and writes it only if the version is unchanged. If another consumer won the race (a `ConditionalCheckFailed` or
`TransactionConflict` cancellation), it backs off for a few randomised milliseconds, re-reads, and retries, up
to `max-version-retries`. No locks are held, so throughput stays high when invoices are not contended, which is
the common case.

The integration test `concurrentPaymentsToOneInvoiceLoseNoUpdates` fires 20 payments at one invoice across 4
consumer threads and asserts that the invoice ends at exactly the sum, with version 20.

### Failure handling: let SQS do the retrying

The consumer never retries a failed message itself. It leaves the message undeleted, and the queue's
**visibility timeout** and **redrive policy** (`maxReceiveCount: 3`) handle backoff and dead-lettering. That
keeps the consumer stateless, and a crashed consumer loses nothing: its in-flight messages simply reappear.

Redrive re-sends each message before deleting it from the DLQ. A crash in between can only produce a duplicate,
which the ledger already drops.

### Money as integers

Amounts are `long` minor units (paise, cents). No `double` ever touches money. A payment in a different
currency from its invoice is rejected rather than converted.

## API

| Method | Path | Body | Notes |
|---|---|---|---|
| `POST` | `/invoices` | `{"invoiceId","currency","amountDue"}` | `409` if it exists |
| `GET` | `/invoices/{id}` | | `amountPaid`, `status`, `version` |
| `POST` | `/payments` | `{"eventId"?,"invoiceId","amount","currency"}` | `202`; `eventId` defaults to a UUID |
| `POST` | `/admin/dlq/redrive` | | Moves all DLQ messages back |
| `GET` | `/stats` | | Counters + DLQ depth |

Invoice status goes `OPEN` → `PARTIALLY_PAID` → `PAID` (or `OVERPAID`).

## Tests

```bash
mvn verify
```

Integration tests run against real SQS and DynamoDB APIs in a LocalStack container (Testcontainers), so they
exercise the actual conditional writes, transaction cancellations and redrive policy:

- `duplicateDeliveriesAreAppliedOnce`: the same event published 3 times changes the invoice once.
- `concurrentPaymentsToOneInvoiceLoseNoUpdates`: 20 concurrent payments, no lost update.
- `poisonMessageGoesToDlqAndRedriveRecoversIt`: a payment for a missing invoice is dead-lettered after 3
  attempts, then applied after the invoice is created and the DLQ is redriven.

## Configuration

`src/main/resources/application.yml`:

| Property | Default | Meaning |
|---|---|---|
| `app.consumer.concurrency` | `4` | Consumer threads |
| `app.queue.max-receive-count` | `3` | Failed receives before a message goes to the DLQ |
| `app.queue.visibility-timeout-seconds` | `5` | Delay before a failed message is retried |
| `app.reconciliation.max-version-retries` | `5` | Re-read/retry attempts on a version conflict |
| `app.reconciliation.failure-rate` | `0.0` | Fraction of messages to fail on purpose (demo) |
| `app.aws.endpoint` | `http://localhost:4566` | AWS endpoint (LocalStack by default) |

## What I'd add for production

- Partition hot invoices (or use a FIFO queue grouped by `invoiceId`) if one invoice gets very high write volume.
- A TTL on `processed-events` sized to the longest possible redelivery window.
- Alarms on DLQ depth and age of oldest message; Micrometer metrics instead of in-memory counters.
- Separate non-retryable failures (unknown currency, malformed message) and dead-letter them immediately.

## License

MIT
