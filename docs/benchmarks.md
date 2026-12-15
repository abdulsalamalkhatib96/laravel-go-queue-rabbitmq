# Benchmarks

Reproduce with a disposable RabbitMQ 4.4.1 broker:
```sh
RABBITMQ_TEST_URL=amqp://guest:guest@localhost:5672/ go test -run '^$' \
  -bench BenchmarkPublishBatch -benchtime=10x -benchmem -count=3 .
```
Each operation publishes 64 small messages, using either BatchSize 1 or 64,
with confirms. The test does not measure worker execution or end-to-end
latency. Use representative payload sizes, publisher concurrency, quorum
replication and network RTT for deployment decisions.

Historical GitHub Actions run 47788231749, three iterations on one broker:
single 67.273 ms/op, 314056 B/op, 7281 allocs/op;
batch 5.670 ms/op, 169725 B/op, 3243 allocs/op.
Approximately 11.9x faster in that smoke measurement, not a throughput SLA.


## End-to-end baseline

```sh
RABBITMQ_TEST_URL=amqp://guest:guest@localhost:5672/ go test -run '^$' -bench BenchmarkPublishReserveAck -benchtime=100x -benchmem -count=3 .
```

This includes confirmed publish, reservation and acknowledgement. The concurrent-worker regression tests unique delivery in a failure-free run; it does not promise exactly-once delivery after failure. Record broker topology, RTT, worker count and payload size with every measurement. No throughput SLA is asserted.

## Replicated workload

Run `GOFLAGS=-v bash scripts/test-cluster.sh` only on a disposable Docker
host. The script creates a three-broker RabbitMQ 4.4.1 cluster and kills
one broker during the separate failover check. Before that fault, four
concurrent publishers on a shared driver each send 16 confirmed batches
of 32 persistent jobs to a quorum queue. Four workers reserve and acknowledge
2,048 jobs with prefetch 32. Every eighth payload is 16 KiB, the others 1 KiB.
Each synthetic ID and all payload bytes must match. All reservation slots
must be returned. The test reports aggregate jobs per second and nearest-rank
p95 batch confirmation time under the race detector, including client queueing.
The fault phase checks recovery separately. Production workloads still need
application-specific sizing and idempotent consumers.
