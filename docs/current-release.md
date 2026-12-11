# v0.10.0 — Public beta

Opt-in single-queue streaming consumption with bounded QoS prefetch, generation-safe ACK/requeue, concurrent worker regression tests and end-to-end benchmarks. Default priority polling is unchanged. Updated TLS validation and security dependencies.

Compatibility: Laravel Go v0.2.0, Go 1.27 (CI patched to 1.27.5). See README and existing operational documentation for supported versions and limits. CI is required for this release. This is a public beta, not an independent security audit or production certification.

```sh
go get github.com/abdulsalamalkhatib96/laravel-go-queue-rabbitmq@v0.10.0
```
