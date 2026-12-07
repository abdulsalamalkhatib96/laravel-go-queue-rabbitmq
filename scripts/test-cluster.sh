#!/usr/bin/env bash
set -euo pipefail
# Disposable local cluster only. Never point at a production deployment.
network=odm-rabbit-ci
docker network create "$network" >/dev/null
cleanup() {
  docker rm -f odm-rabbit-1 odm-rabbit-2 odm-rabbit-3 >/dev/null 2>&1 || true
  docker network rm "$network" >/dev/null 2>&1 || true
}
trap cleanup EXIT
for i in 1 2 3; do
  name="odm-rabbit-$i"
  docker run -d --name "$name" --hostname "$name" --network "$network" \
    -p "127.0.0.1:$((5672+i)):5672" \
    -e RABBITMQ_ERLANG_COOKIE=odm-ci-only-cookie \
    -e RABBITMQ_DEFAULT_USER=test -e RABBITMQ_DEFAULT_PASS=test-only-password \
    rabbitmq:4.4.1 >/dev/null
done
for i in 1 2 3; do
  name="odm-rabbit-$i"
  for attempt in $(seq 1 60); do
    if docker exec "$name" rabbitmq-diagnostics -q ping >/dev/null 2>&1; then break; fi
    sleep 2
  done
  docker exec "$name" rabbitmqctl await_startup
done
for i in 2 3; do
  docker exec "odm-rabbit-$i" rabbitmqctl join_cluster rabbit@odm-rabbit-1
done
docker exec odm-rabbit-1 rabbitmqctl cluster_status
export RABBITMQ_CLUSTER_TEST_DISPOSABLE=yes
export RABBITMQ_CLUSTER_TEST_URLS='amqp://test:test-only-password@localhost:5673/,amqp://test:test-only-password@localhost:5674/,amqp://test:test-only-password@localhost:5675/'
go test -race -count=1 -run '^TestThreeNodeFailover$' -timeout 3m .
