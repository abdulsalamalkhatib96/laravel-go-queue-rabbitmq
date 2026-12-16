# Optional bounded streaming consumption

Default behavior remains priority-ordered basic.get. Set Config.Prefetch to 1..256 (no larger than MaxReservations) or RABBITMQ_PREFETCH to the same value. This requires exactly one configured queue. The consumer uses basic.consume, manual acknowledgements and broker QoS credit; multiple workers share one consumer channel. Buffered plus delivered-but-unsettled messages consume that credit. No multi-queue priority promise is made in this mode.

ACK is followed by an RPC on the original channel, preserving settlement ordering without closing a healthy stream. A lease expiry, uncertain settlement or channel failure invalidates that stream and requeues its unsettled deliveries, including other workers' jobs and buffered jobs. A subsequent reserve opens a fresh stream. Acquisitions may count toward broker delivery attempts even if a buffered job was never handed to a worker. Jobs must remain idempotent. Never run this mode with a broker consumer timeout shorter than the maximum intended buffered/processing lifetime. PauseReservations stops new local handouts but cannot release prefetched credit; Close after draining work releases it.

On Laravel Go v0.3.0 the default job budget is one try. A buffered job
that the broker redelivers after stream shutdown can exceed this limit
before a worker has run its handler. Keep Prefetch at zero for low-retry
jobs. Before opting in, set an appropriate retry policy and make side
effects idempotent. Streaming ACK and the following queue inspection now
share an exclusive per-stream gate with channel shutdown.

Run against a disposable RabbitMQ 4.4.1 broker:

```sh
RABBITMQ_TEST_URL=amqp://guest:guest@localhost:5672/ go test -race -run '^TestPrefetch' -count=1 .
RABBITMQ_TEST_URL=amqp://guest:guest@localhost:5672/ go test -run '^$' -bench BenchmarkConsumerDrain -benchtime=10x -benchmem -count=3 .
```

Each benchmark operation drains 32 already-confirmed messages. Compare basic.get and prefetch 16 on the same topology and representative worker concurrency; this is a serial baseline, not a production throughput SLA.
