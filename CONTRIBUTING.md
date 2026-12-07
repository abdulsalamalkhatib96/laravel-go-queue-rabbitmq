# Contributing

Include the package commit/version, Go/Laravel Go/AMQP client/RabbitMQ
versions, topology, sanitized configuration, minimal reproduction, and
expected/actual behavior. Never share passwords or customer payloads.

Run:
```sh
gofmt -w .
go mod tidy
go mod verify
go vet ./...
go test -race -count=1 ./...
```
Use RABBITMQ_TEST_URL for disposable broker integration tests. The cluster
script intentionally kills a local container; do not run it on production.
Changes affecting confirms, retries or reservations must cover ambiguous
outcomes and stale handles. See docs/benchmarks.md for performance tests.
Report vulnerabilities privately (SECURITY.md).
