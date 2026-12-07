# Public API (v0.9 beta)

| Area | API |
| --- | --- |
| Construction | New(Config), NewPackage(...).Named(name) |
| Framework registration | laravel.Package, queue.Driver, queue.BulkPusher, queue.Reserved, optional queue.Failer, io.Closer |
| Sending | Driver.Push, PushBulk |
| Receiving | Reserve, Reserved.Queue, Payload, Attempts, Renew, Delete, Release |
| Operations | Ping, CheckHealth, PauseReservations, ResumeReservations, Clear, ReplayDeadLetters, Close |
| Observability | Metrics, NewManagement, Management.Queue, QueueMetrics |
| Error reporting | BatchError, PublishOutcome, PublishStatus, ReplayResult |

## Configuration

URI is required; use amqps in production. FailoverURIs allows up to seven
additional endpoints with the same scheme and escaped vhost path. They must
belong to one cluster. Query strings and fragments are rejected. TLSConfig
must verify certificates and use TLS 1.2 or higher. Do not mutate referenced
TLS configuration after construction. Prefix defaults to laravel; DefaultQueue
defaults to default; Queues is an explicit allowlist (max 100).

OperationTimeout defaults to 5s (1ms–15s), PollInterval 250ms (10ms–60s),
MaxReservations 64 (1–1024), MaxConcurrentPublishes 16 (1–256),
MaxPayloadBytes 1 MiB (1–16 MiB), BatchSize 64 (1–256). Clear, DeadLetter and
Replay are opt-in. Use dedicated names and vhosts. See README for environment
configuration. Configuration fields are application-owned, not request input.

## Error semantics

Use errors.Is for ErrClosed, ErrInvalidConfig, ErrUnknownQueue,
ErrUnsupportedBroker, ErrBrokerUnavailable, ErrPublishUncertain,
ErrPublishNack, ErrUnroutable, ErrPartialClear, ErrReservationsPaused,
ErrReplayDisabled, ErrManagement. Use errors.As for *BatchError.
A failed batch reports per-item input index, generated message ID when
available and status (confirmed/rejected/uncertain/unsent), plus counts.
Do not retry the entire batch; only unsent entries are known unattempted.
Even a broker NACK is not a universal proof that a copy does not exist.
Preflight validation returns an error before any message is sent.

A false settlement means ownership was lost. A settlement error may mean
the ACK succeeded or the delivery was returned. Publisher confirmation and
consumer acknowledgment are not one atomic operation. Business operations
must be idempotent. Message IDs are not a deduplication guarantee.
Laravel's own payload ID is distinct from the broker message ID.
Never use independent clusters as failover endpoints.

## Compatibility

Target: Go 1.27.x, Laravel Go v0.2.0, amqp091-go v1.17.0, RabbitMQ 4.4.1
(quorum queues). CI tests the single broker with management enabled and a
three-node quorum cluster. Other RabbitMQ 4.4+ versions accepted by the
version guard are not certified. RabbitMQ 4.3 and older are unsupported.
Laravel Go and this module are pre-1.0. Validate on staging before upgrading.

The driver does not implement queue.Sizer, FIFO deduplication, broker-wide
DLX policies, or PHP serialized payload compatibility. Local counters are not
a cluster snapshot. Health is a connectivity probe, not a quorum write probe.
