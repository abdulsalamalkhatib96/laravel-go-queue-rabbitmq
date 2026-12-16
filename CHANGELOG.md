# Changelog

## v0.11.0-beta.1 — Beta

Shared prefetch streams serialize settlement with channel shutdown. Canceled reservations can stop waiting for stream replacement. The cluster test uses isolated containers and verifies 2,048 jobs with a quorum queue.

Use RabbitMQ 4.4 or later. Prefetch remains opt-in for a single queue. Preserve idempotency in handlers and test failover under the intended workload. Independent security review and deployment feedback are pending.

## v0.10.0 — Public beta

- Opt-in single-queue streaming consumption with bounded QoS prefetch, generation-safe ACK/requeue, concurrent worker regression tests and end-to-end benchmarks. Default priority polling is unchanged. Updated TLS validation and security dependencies.
- Tested by the full existing CI matrix on the release commit, including vulnerability checks.
- Pre-1.0 API; not an independent security audit or production certification.

## v0.9.0 — First public beta

- Native Laravel Go queue driver and framework-owned lifecycle.
- RabbitMQ quorum queues, native delayed jobs, retry attempt metadata,
  publisher confirms, bounded channel pooling and pipelined batches.
- Per-message batch failure outcomes, lease renewal and generation isolation.
- Opt-in application dead-letter queues and explicit replay.
- Same-cluster endpoint failover, local pause/resume, health and metrics.
- Single-node and three-node failure testing, worker integration, benchmark
  smoke checks and vulnerability scanning.
- API contract, PHP migration guide, security and contribution guidance.

Targets Go 1.27.x, Laravel Go v0.2.0, amqp091-go v1.17.0, RabbitMQ 4.4.1.
Pre-1.0 API; no production certification, exactly-once delivery, or
independent security audit. See README for supported behavior and limits.
