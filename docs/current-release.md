# RabbitMQ queue driver v0.11.0-beta.1

**Beta for evaluation.** The Laravel Go integration targets `go.laravel.com v0.3.0`. Verification uses Go 1.27.5.

Shared prefetch streams serialize settlement with channel shutdown. Canceled reservations can stop waiting for stream replacement. The cluster test uses isolated containers and verifies 2,048 jobs with a quorum queue.

## Installation

```sh
go get github.com/abdulsalamalkhatib96/laravel-go-queue-rabbitmq@v0.11.0-beta.1
```

## Before upgrading

Use RabbitMQ 4.4 or later. Prefetch remains opt-in for a single queue. Preserve idempotency in handlers and test failover under the intended workload. Independent security review and deployment feedback are pending.

The previous v0.10.0 beta targets Laravel Go v0.2.0. Select the exact version when testing this prerelease.
