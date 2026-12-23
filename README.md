# ![Laravel Go RabbitMQ • Queue delivery and retries](https://raw.githubusercontent.com/abdulsalamalkhatib96/abdulsalamalkhatib96/main/banners/queue-rabbitmq.png)

[![Tagged v0.11.0-beta.1](https://img.shields.io/badge/tag-v0.11.0--beta.1-096879?style=flat-square)](https://github.com/abdulsalamalkhatib96/laravel-go-queue-rabbitmq/tree/v0.11.0-beta.1)
[![CI on main](https://github.com/abdulsalamalkhatib96/laravel-go-queue-rabbitmq/actions/workflows/ci.yml/badge.svg?branch=main)](https://github.com/abdulsalamalkhatib96/laravel-go-queue-rabbitmq/actions/workflows/ci.yml)
[![License MIT](https://img.shields.io/badge/license-MIT-14324c?style=flat-square)](LICENSE)
[![Go Reference](https://pkg.go.dev/badge/github.com/abdulsalamalkhatib96/laravel-go-queue-rabbitmq.svg)](https://pkg.go.dev/github.com/abdulsalamalkhatib96/laravel-go-queue-rabbitmq)

[Example](#installation) · [All 14 packages](https://github.com/abdulsalamalkhatib96/abdulsalamalkhatib96/blob/main/PACKAGES.md) · [Releases](https://github.com/abdulsalamalkhatib96/laravel-go-queue-rabbitmq/releases) · [Issues](https://github.com/abdulsalamalkhatib96/laravel-go-queue-rabbitmq/issues)

| Tagged version | Go module | Laravel Go target | Status |
| --- | --- | --- | --- |
| [v0.11.0-beta.1](https://github.com/abdulsalamalkhatib96/laravel-go-queue-rabbitmq/tree/v0.11.0-beta.1) | 1.27+ | v0.3.0 | Public beta |

> **v0.11.0-beta.1** targets Laravel Go v0.3.0. The previous v0.10.0 beta targets v0.2.0. Review the [upgrade notes](docs/current-release.md) before changing versions.

An independent RabbitMQ queue driver for Laravel Go, built on the official AMQP 0-9-1 Go client. This is the v0.11.0-beta.1 public beta. API compatibility is not guaranteed until v1.0; this independent project is not affiliated with Laravel or RabbitMQ and is not production-certified. MIT license.

## Target compatibility

- Go 1.27.5 recommended, Laravel Go v0.3.0, amqp091-go v1.17.0.
- RabbitMQ 4.4+ quorum queues (CI target: 4.4.1). Native delayed delivery uses `x-opt-delivery-time`; older brokers are deliberately rejected. No delayed-message plugin or per-delay queues.
- A durable quorum deployment and synchronized clocks are required for production. An HA deployment needs multiple RabbitMQ nodes; single-node CI is not HA certification.

## Installation

```sh
go get github.com/abdulsalamalkhatib96/laravel-go-queue-rabbitmq@v0.11.0-beta.1
```

Append to your Laravel `Options.Packages`:

```go
import rabbitmq "github.com/abdulsalamalkhatib96/laravel-go-queue-rabbitmq"
// In bootstrap configuration:
// Packages: []laravel.Package{rabbitmq.NewPackage()},
```

```dotenv
QUEUE_CONNECTION=rabbitmq
RABBITMQ_URL=amqp://guest:guest@localhost:5672/
RABBITMQ_PREFIX=myapp
RABBITMQ_QUEUE=default
RABBITMQ_QUEUES=default,high,low
RABBITMQ_DEAD_LETTER=false
```

For production, configure a dedicated vhost/account and `amqps://` with verified certificates. Never commit a real URI. Queues are allowlisted and declared durable quorum queues as `<prefix>.<logical queue>`. An existing incompatible topology is an error, not silently changed. The driver disables the queue delivery limit to let Laravel control retry exhaustion; use Laravel failed-job storage, and review broker policies for TTL, queue length, overflow, dead lettering and consumer timeout. Do not share these queues with foreign publishers or Laravel PHP workers; payload formats differ.

Alternatively construct `New(Config{URI: ..., Queues: ...})` and register as `queue.Connection{Driver: driver, Queue: "default"}`. Call `Ping` before serving if you require eager topology verification. The native framework closes `io.Closer` drivers; standalone callers must call `Close` after workers and publishers drain. Multiple named packages can be configured via `NewPackage(...).Named("other")`.

## Contract and semantics

- Implements `queue.Driver`, `queue.Reserved`, `queue.BulkPusher` and `io.Closer`. Laravel owns the job retry/backoff/failed-job policy. The driver does not parse Laravel's opaque job payload.
- Separate lazy producer and consumer connections. Publishers reuse a bounded pool of exclusive confirm-enabled channels. Each reservation is bound to its original AMQP channel and delivery tag, never a replacement connection; the opt-in single-queue streaming mode shares a channel. Reconnect on a later operation, never silently retry an uncertain publish. Concurrent reservations/publishes are bounded by configuration.
- Publish persistent messages to the default exchange with mandatory routing and broker confirms. An uncertain outcome is an error and may represent a stored message. `PushBulk` pipelines bounded batches (default 64, configurable 1–256) before draining confirms. It is not atomic. `BatchError` exposes confirmed, rejected, uncertain and unsent counts; a failed batch can contain confirmed messages outside a contiguous prefix. Inspect BatchError.Outcomes for input indices, generated broker message IDs and individual statuses. Do not blindly retry the whole batch.
- `Reserve` defaults to `basic.get` in caller order. Optional single-queue streaming with broker QoS is described in [prefetch](docs/prefetch.md). `Renew` extends a local monotonic lease; on expiry the delivery channel is closed, requeuing any unacked message. `Delete` ACKs and uses an ordering barrier (same-channel passive inspection, serialized per shared stream). `Release` confirms a replacement with a persisted attempt offset before ACKing the original. Unexpected requeue uses the quorum queue `x-acquired-count` header when available (otherwise `x-delivery-count`), so non-failure returns also count as acquisitions. At-least-once behavior means duplicate processing is possible (especially after failure between publish and ACK); jobs must be idempotent. By default Laravel records failed jobs. Opt-in DeadLetter changes this behavior: Laravel invokes the reservation's Failer and the driver stores the failed payload in a dedicated durable quorum queue.
- AMQP RPC calls are not context-aware. To bound a blocked RPC, cancellation/timeout closes that connection generation; other operations on the same lane may also fail or be redelivered. The consumer and producer lanes are isolated from each other. No exactly-once or fencing guarantee for business side effects.
- `Clear` is refused by default (`ErrPartialClear`). `AllowPartialClear` enables AMQP broker purge only, which cannot revoke already reserved work and may not cover every delayed message. Stop workers and use broker tooling for full destructive clearing. `queue.Sizer` is deliberately not implemented: AMQP alone does not provide authoritative pending/delayed/reserved breakdowns. No misleading zero counts. Use the explicit metrics API described below.
- `Close` aborts sockets and returns unacked deliveries; call it after the host drains work. Active reservation handles then become invalid. Connection-loss notifications invalidate local reservations and release their capacity promptly; lease expiration remains a fallback. Broker network partitions can delay actual requeue beyond the local lease.

## Development

```sh
go mod tidy
go mod verify
go vet ./...
go test -race ./...
RABBITMQ_TEST_URL=amqp://guest:guest@localhost:5672/ go test -race -count=1 ./...
```

Use a disposable broker: integration tests declare and delete uniquely named queues. Check CI for the exact commit. Check the Actions run for the exact release commit. CI provisions RabbitMQ 4.4.1. Dependency checksums are committed; CI requires a clean tidy. See [architecture and roadmap](docs/architecture.md).

## v0.2: pooling, failed jobs and monitoring

### Publisher channel pooling and batches

`MaxConcurrentPublishes` bounds concurrent channel leases (default 16).
Idle confirm channels are reused only within the same connection generation,
after all pending notifications have been consumed. Failed or uncertain channels
are discarded. `BatchSize` bounds each confirmation window; a 16 MiB batch
body budget further limits the window. Consumers still own one channel per
reservation. Queue declarations are checked on each operation.

### Dead-letter queues

Enable with `RABBITMQ_DEAD_LETTER=true` or `Config.DeadLetter = true`.
Each logical queue has a separate durable `<prefix>.<queue>.dead` quorum queue.
The framework invokes `queue.Failer` for permanent job failures; the driver
publishes the original opaque body, original message ID, attempt count,
logical queue name and failure timestamp, waits for publisher confirmation,
and only then acknowledges the original delivery. Error text is intentionally
not copied into the broker. Laravel's ordinary failed-jobs storage is bypassed
when this mode is enabled. It is off by default.

These are application-level failure queues, not a broker-wide dead-letter
exchange policy: broker TTL, overflow, and malformed foreign messages are
not automatically routed here. Replay is an explicit opt-in operation described below. A crash between the
confirmed dead-letter publish and ACK may duplicate a failed job. Inspect
and replay only with an explicit idempotency and access-control policy.
The .dead suffix is reserved for configured queues when this feature is enabled.

### Queue metrics

```go
local := driver.Metrics()
management, err := rabbitmq.NewManagement(rabbitmq.ManagementConfig{
    BaseURL: "https://rabbitmq-admin.example.com",
    VHost: "/",
    Username: monitorUser,
    Password: monitorPassword,
})
if err != nil { return err }
depth, err := management.Queue(ctx, driver, "default", false)
```

Local counters report confirmed/rejected/uncertain publishes (including retry
and failure copies), reservations, successful ACKs/releases/dead-letter
settlements, settlement errors and pool reuse. They are process-local and
not a transactional snapshot. ActiveReservations may include disconnected
handles until cleanup. HTTP management metrics are sampled broker values
and may lag; missing fields are nil, not zero. Delayed count is provided
only if the server explicitly reports it. Use `dead=true` for failure-queue
metrics. The management endpoint and credentials are trusted deployment
configuration. HTTPS is required unless AllowHTTP is explicitly enabled for
local testing. Redirects are not followed. Do not expose management access
to untrusted requests. We still do not implement Laravel's Sizer because
the full delayed/reserved count contract is not guaranteed.

## v0.3: failover and operational controls

```dotenv
RABBITMQ_URL=amqps://worker:password@node1.example.com/%2F
RABBITMQ_FAILOVER_URLS=amqps://worker:password@node2.example.com/%2F,amqps://worker:password@node3.example.com/%2F
RABBITMQ_DEAD_LETTER=true
RABBITMQ_ALLOW_DEAD_LETTER_REPLAY=false
```

The primary URI and up to seven alternate endpoints MUST address the same
RabbitMQ cluster and vhost; the driver checks scheme and escaped vhost path,
not cluster identity. Never configure independent brokers as failover nodes:
identical queue names on separate clusters do not replicate messages.
Prefer a dedicated cluster DNS name and verified certificates; TLSConfig
with an explicit ServerName must be valid for all endpoints. URL-encode
commas in credentials before using the comma-separated environment variable.

Each connection lane independently retains its healthy endpoint. On the next
operation after connection loss, it rotates through endpoints, bounded by the
operation deadline, sharing the remaining budget across candidates. No message
publish is automatically retried after uncertain delivery. A new connection
cannot settle any previous delivery tag. Socket loss invalidates local
reservations and frees their slots; broker redelivery depends on failure
detection and quorum availability. The driver cannot guarantee a 60-second
broker recovery under network partition or majority loss.

`CheckHealth(ctx)` checks both AMQP lanes using channel round trips and reports
endpoint indices without exposing URIs. `Ping(ctx)` also declares topology.
Neither is proof of replicated publish availability. Monitor queue leader and
quorum state using RabbitMQ tooling. `PauseReservations()` and
`ResumeReservations()` affect only the local instance; existing/in-flight
jobs can finish. Paused Reserve returns ErrReservationsPaused; stop workers
or handle that error explicitly during maintenance.

### Explicit DLQ replay

```go
result, err := driver.ReplayDeadLetters(ctx, "default", 10, 0)
```

Requires both DeadLetter and AllowDeadLetterReplay. The operator chooses
the logical queue, maximum 1–1000 messages per call, and optional delay.
Replay validates the original queue header, preserves body and message ID,
resets the driver's attempt offset, positively confirms the replacement,
then ACKs the original. Stops on first error; reports confirmed replacements,
removed originals and uncertain publishes separately. This operation is not
transactional. Do not blindly retry on ambiguous outcomes. The opaque Laravel
payload (including dispatch timestamp, chains and batch metadata) is unchanged;
validate that application-level retry deadlines and job state permit replay.
There is no automatic replay scheduler. Use with a dedicated operator role.

### Failure-mode and performance validation

CI includes a separate three-node cluster scenario (one node stopped while a
delivery is outstanding), silent TCP endpoint and established-connection partition failover tests, replay and
local operational controls. A three-node cluster tolerates one member failure
only while a quorum remains. The test does not certify arbitrary partitions,
cross-region deployment or loss of a majority. See docs/architecture.md.

## Public beta references

- [API and compatibility contract](docs/api.md)
- [Migration from Laravel PHP](docs/php-migration.md)
- [Benchmarks](docs/benchmarks.md)
- [Security policy](SECURITY.md)
- [Changelog](CHANGELOG.md)
- [Contributing](CONTRIBUTING.md)
- [Release gates](docs/release.md)

AMQP endpoint URI query strings and fragments are rejected; use Config for
supported connection controls. TLS certificate verification is mandatory for
AMQPS. Configure a shared vhost and the same cluster for every failover endpoint.
Report reproducible problems through GitHub Issues, with sanitized metadata.

## Configuration logging

Formatting a connection or provider configuration with `fmt` or encoding it as JSON now produces a redacted value. Use explicit application configuration fields for persistence. Never log individual credentials or URLs.
