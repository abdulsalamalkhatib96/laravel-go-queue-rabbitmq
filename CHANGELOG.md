# Changelog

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
