#!/usr/bin/env bash
set -euo pipefail
# A private network and per-run names protect unrelated Docker fixtures.
run="odm-rabbit-$$-$RANDOM"
network=$(docker network create "$run")
owned=()
urls=""
cleanup() {
  status=$?
  for id in "${owned[@]}"; do
    if [ "$status" -ne 0 ]; then
      docker inspect --format '{{json .State}}' "$id" || true
      docker logs --tail 150 "$id" 2>&1 || true
    fi
    docker rm -f -v "$id" >/dev/null 2>&1 || true
  done
  docker network rm "$network" >/dev/null 2>&1 || true
}
trap cleanup EXIT
for i in 1 2 3; do
  name="$run-$i"
  # Limit Erlang schedulers and dirty scheduler counts on small CI runners.
  # Set the cookie in a file as the image's rabbitmq user, not via deprecated
  # RABBITMQ_ERLANG_COOKIE entrypoint behavior.
  id=$(docker run -d --label "laravel-go.test=$run" --name "$name" --hostname "$name" --network "$network" \
    -p "127.0.0.1::5672" \
    -e 'RABBITMQ_SERVER_ADDITIONAL_ERL_ARGS=+S 2:2 +SDcpu 1 +SDio 1' \
    -e 'RABBITMQ_CTL_ERL_ARGS=+S 1:1 +SDcpu 1 +SDio 1' \
    -e RABBITMQ_DEFAULT_USER=test -e RABBITMQ_DEFAULT_PASS=test-only-password \
    --entrypoint bash rabbitmq:4.4.1 -ec \
    'umask 077; printf "%s" odm-ci-only-cookie > /var/lib/rabbitmq/.erlang.cookie; chown rabbitmq:rabbitmq /var/lib/rabbitmq/.erlang.cookie; exec docker-entrypoint.sh rabbitmq-server')
  [[ "$id" =~ ^[a-f0-9]{64}$ ]]
  owned+=("$id")
  address=$(docker port "$id" 5672/tcp)
  [[ "$address" =~ ^127\.0\.0\.1:[0-9]+$ ]]
  urls="${urls}${urls:+,}amqp://test:test-only-password@$address/"
  ready=no
  for attempt in $(seq 1 60); do
    test "$(docker inspect --format '{{.State.Running}}' "$id")" = true
    if docker exec "$id" rabbitmq-diagnostics -q check_running >/dev/null 2>&1; then
      ready=yes
      break
    fi
    sleep 2
  done
  test "$ready" = yes
done
for i in 1 2; do
  docker exec "${owned[$i]}" rabbitmqctl join_cluster "rabbit@$run-1"
done
docker exec "${owned[0]}" rabbitmqctl cluster_status
export RABBITMQ_CLUSTER_TEST_DISPOSABLE=yes
export RABBITMQ_CLUSTER_TEST_URLS="$urls"
export RABBITMQ_CLUSTER_TEST_OWNER="$run"
export RABBITMQ_CLUSTER_TEST_NODE="${owned[0]}"
go test -race -count=1 -run '^TestThreeNodeFailover$' -timeout 3m .
