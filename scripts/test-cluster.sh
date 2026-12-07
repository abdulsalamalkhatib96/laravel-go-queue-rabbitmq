#!/usr/bin/env bash
set -euo pipefail
# Disposable cluster, with fixed local test names. Never run on production.
network=odm-rabbit-ci
docker network create "$network" >/dev/null
cleanup() {
  status=$?
  if [ "$status" -ne 0 ]; then
    docker ps -a
    for i in 1 2 3; do
      docker inspect --format '{{json .State}}' "odm-rabbit-$i" || true
      docker logs --tail 150 "odm-rabbit-$i" 2>&1 || true
    done
  fi
  docker rm -f odm-rabbit-1 odm-rabbit-2 odm-rabbit-3 >/dev/null 2>&1 || true
  docker network rm "$network" >/dev/null 2>&1 || true
}
trap cleanup EXIT
for i in 1 2 3; do
  name="odm-rabbit-$i"
  # Limit Erlang schedulers and dirty scheduler counts on small CI runners.
  # Set the cookie in a file as the image's rabbitmq user, not via deprecated
  # RABBITMQ_ERLANG_COOKIE entrypoint behavior.
  docker run -d --name "$name" --hostname "$name" --network "$network" \
    -p "127.0.0.1:$((5672+i)):5672" \
    -e 'RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS=+S 2:2 +SDcpu 1 +SDio 1' \
    -e 'RABBITMQ_CTL_ERL_ARGS=+S 1:1 +SDcpu 1 +SDio 1' \
    -e RABBITMQ_DEFAULT_USER=test -e RABBITMQ_DEFAULT_PASS=test-only-password \
    --entrypoint bash rabbitmq:4.4.1 -ec \
    'umask 077; printf "%s" odm-ci-only-cookie > /var/lib/rabbitmq/.erlang.cookie; chown rabbitmq:rabbitmq /var/lib/rabbitmq/.erlang.cookie; exec docker-entrypoint.sh rabbitmq-server' >/dev/null
  ready=no
  for attempt in $(seq 1 60); do
    test "$(docker inspect --format '{{.State.Running}}' "$name")" = true
    if docker exec "$name" rabbitmq-diagnostics -q check_running >/dev/null 2>&1; then
      ready=yes
      break
    fi
    sleep 2
  done
  test "$ready" = yes
done
for i in 2 3; do
  docker exec "odm-rabbit-$i" rabbitmqctl join_cluster rabbit@odm-rabbit-1
done
docker exec odm-rabbit-1 rabbitmqctl cluster_status
export RABBITMQ_CLUSTER_TEST_DISPOSABLE=yes
export RABBITMQ_CLUSTER_TEST_URLS='amqp://test:test-only-password@localhost:5673/,amqp://test:test-only-password@localhost:5674/,amqp://test:test-only-password@localhost:5675/'
go test -race -count=1 -run '^TestThreeNodeFailover$' -timeout 3m .
