# Migrating from Laravel PHP RabbitMQ

This is a native Laravel Go queue.Driver, not a port of PHP's serialized job
format. Do not consume a queue shared with PHP Laravel workers.

| PHP Laravel concept | Go equivalent |
| --- | --- |
| Queue connection | rabbitmq.NewPackage() in laravel.Options.Packages |
| QUEUE_CONNECTION | rabbitmq |
| Job dispatch | queue.Dispatch(ctx, MyJob{...}) |
| Queue selection | queue.OnQueue("high").Dispatch(ctx, job) |
| Delay | queue.Delay(duration).Dispatch(ctx, job) |
| Tries / backoff | JobOptions() queue.Options |
| Manual release | return queue.Release(delay) |
| Permanent failure | return queue.Fail(err) |
| Worker | application binary queue:work (see framework help) |
| Failed jobs | Laravel storage by default; optional .dead quorum queue |

Register Go job structs in Laravel Options.Jobs. Implement Handle(ctx)
and JobOptions where needed. Drain or migrate old jobs via application-level
translation, using a separate prefix/vhost for Go. Preserve business-level
idempotency keys and revalidate scheduling, retry deadlines, batch and chain
behavior. Do not translate opaque PHP payloads automatically.

Staging checklist: authenticated TLS, quorum replicas, real worker dispatch
and retry, failure storage, replay, lost confirms, one-node outage and
application shutdown. Use an outbox if dispatch must be coupled to SQL writes.
