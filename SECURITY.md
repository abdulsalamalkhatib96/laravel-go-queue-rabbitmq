# Security policy

The first public version is a pre-1.0 beta, not independently audited.
Report vulnerabilities privately via GitHub private vulnerability reporting
if enabled, or contact the maintainer privately. Do not include real tokens,
AMQP URLs, customer payloads or credentials in public issues.

- Use AMQPS with verified certificates and least-privilege vhost credentials.
- Keep queues exclusive to trusted Go workers and producers. Raw job payloads
  are opaque; arbitrary publishers can inject work or poison metadata.
- Configure failover endpoints in the same cluster and verify quorum and
  external broker policies. Do not accept endpoint URLs from HTTP requests.
- Keep management credentials separate; HTTPS is mandatory unless explicitly
  opted into local HTTP testing. Redirects are disabled.
- Keep purge and DLQ replay disabled unless an operator explicitly enables
  them. Restrict operational access; local pause is not a distributed lock.
- Publish confirms do not provide exactly-once processing. Use idempotency,
  outbox patterns and reconciliation. Never log full job bodies or URLs.
- Failed or malformed foreign metadata may block progress until an operator
  inspects the queue. Do not silently discard unrecognized messages.
- CI runs govulncheck; a clean scan does not prove absence of vulnerabilities.
