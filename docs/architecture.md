# Architecture and staged releases

`Laravel queue.Worker -> queue.Driver -> publisher/consumer lane -> RabbitMQ quorum queues`.

Laravel owns retries and permanent failure; the driver owns transport, attempt metadata, scheduling, reservation and settlement. Keep job payload opaque. Use native RabbitMQ 4.4 delivery times rather than fragile TTL-per-delay queues. Producer confirmation precedes original ACK on release; this favors duplicates over loss and is not atomic. Never use a new connection to settle an old delivery tag. A timeout may reset an entire lane because channel RPCs cannot be canceled individually.

| Target | Scope | Gate |
| --- | --- | --- |
| v0.1.0 | Native registration, quorum topology, confirmed publishing, native delays, priority polling, lease/renew/delete/release, connection recovery, bounded concurrency | Compile with real dependencies, commit go.sum, RabbitMQ integration and race tests |
| v0.2.0 | Bounded publisher channel pool, pipelined batch confirms, opt-in application failure queues and management metrics | Benchmark and verify partial failures, unroutable messages, backpressure and queue policies |
| v0.3.0 | Same-cluster endpoint rotation, connection generation invalidation, explicit replay, local pause/resume, two-lane health, fault injection and three-node quorum test | Prove loss/duplicate behavior across broker restart, connection partitions and worker crash |
| v0.9.0 | Public beta | Public API contract, real Laravel Worker integration, confirm edge cases, release automation and security guidance |
| v1.0.0 | Stable supported API | Real deployments, independent review, compatibility and failure-mode evidence |

Do not emulate Laravel PHP RabbitMQ payloads. Do not silently enable a purge or implement inaccurate Sizes. Management metrics are read-only and sampled; application-level dead letters are opt-in. No custom exchange routing, automatic DLQ replay or broker-wide DLX policy. The three-node failover scenario passed on commit 2fc720ce9a6082bdc26aeb280fc806e361d9da2d. Release requires all CI gates on the exact release commit; neither the scenario nor the vulnerability scan constitutes production certification.
