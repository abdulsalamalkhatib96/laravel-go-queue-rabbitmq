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
