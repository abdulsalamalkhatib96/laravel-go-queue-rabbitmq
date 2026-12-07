# Laravel Go Queue RabbitMQ

An independent RabbitMQ queue driver for Laravel Go, built on the official AMQP 0-9-1 Go client. This is an unverified initial development snapshot, not a published release or a production guarantee. MIT license.

## Target compatibility

- Go 1.27, Laravel Go v0.2.0, amqp091-go v1.17.0.
- RabbitMQ 4.4+ quorum queues (CI target: 4.4.1). Native delayed delivery uses `x-opt-delivery-time`; older brokers are deliberately rejected. No delayed-message plugin or per-delay queues.
- A durable quorum deployment and synchronized clocks are required for production. An HA deployment needs multiple RabbitMQ nodes; single-node CI is not HA certification.

## Installation (after publishing)

```sh
go get github.com/abdulsalamalkhatib96/laravel-go-queue-rabbitmq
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
```

For production, configure a dedicated vhost/account and `amqps://` with verified certificates. Never commit a real URI. Queues are allowlisted and declared durable quorum queues as `<prefix>.<logical queue>`. An existing incompatible topology is an error, not silently changed. The driver disables the queue delivery limit to let Laravel control retry exhaustion; use Laravel failed-job storage, and review broker policies for TTL, queue length, overflow, dead lettering and consumer timeout. Do not share these queues with foreign publishers or Laravel PHP workers; payload formats differ.

Alternatively construct `New(Config{URI: ..., Queues: ...})` and register as `queue.Connection{Driver: driver, Queue: "default"}`. Call `Ping` before serving if you require eager topology verification. The native framework closes `io.Closer` drivers; standalone callers must call `Close` after workers and publishers drain. Multiple named packages can be configured via `NewPackage(...).Named("other")`.

## Contract and semantics

- Implements `queue.Driver`, `queue.Reserved`, `queue.BulkPusher` and `io.Closer`. Laravel owns the job retry/backoff/failed-job policy. The driver does not parse Laravel's opaque job payload.
- Separate lazy producer and consumer connections. Each reservation owns its original AMQP channel and delivery tag, never a replacement connection. Reconnect on a later operation, never silently retry an uncertain publish. Concurrent reservations/publishes are bounded by configuration.
- Publish persistent messages to the default exchange with mandatory routing and broker confirms. An uncertain outcome is an error and may represent a stored message. `PushBulk` uses sequential confirmed publishes, not a transactional batch or a single round trip.
- `Reserve` polls `basic.get` in caller order; no prefetch. `Renew` extends a local monotonic lease; on expiry the delivery channel is closed, requeuing any unacked message. `Delete` ACKs and closes the original channel. `Release` confirms a replacement with a persisted attempt offset before ACKing the original. Unexpected requeue uses the quorum queue `x-delivery-count` header. At-least-once behavior means duplicate processing is possible (especially after failure between publish and ACK); jobs must be idempotent. The framework still owns failed-job recording; there is no `queue.Failer` implementation.
- AMQP RPC calls are not context-aware. To bound a blocked RPC, cancellation/timeout closes that connection generation; other operations on the same lane may also fail or be redelivered. The consumer and producer lanes are isolated from each other. No exactly-once or fencing guarantee for business side effects.
- `Clear` is refused by default (`ErrPartialClear`). `AllowPartialClear` enables AMQP broker purge only, which cannot revoke already reserved work and may not cover every delayed message. Stop workers and use broker tooling for full destructive clearing. `queue.Sizer` is deliberately not implemented: AMQP alone does not provide authoritative pending/delayed/reserved breakdowns. No misleading zero counts.
- `Close` aborts sockets and returns unacked deliveries; call it after the host drains work. Active reservation handles then become invalid. Lease cleanup is bounded by the lease and operation timeout. Broker network partitions can delay actual requeue beyond the local lease.

## Development

```sh
go mod tidy
go mod verify
go vet ./...
go test -race ./...
RABBITMQ_TEST_URL=amqp://guest:guest@localhost:5672/ go test -race -count=1 ./...
```

Use a disposable broker: integration tests declare and delete uniquely named queues. The source is formatted; compilation, integration tests, dependency lock and security scan have not yet been verified. CI provisions RabbitMQ 4.4.1. Commit the generated go.sum and tidy go.mod after a successful dependency resolution. See [architecture and roadmap](docs/architecture.md).
