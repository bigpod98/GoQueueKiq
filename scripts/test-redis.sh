#!/bin/sh
# Runs the Redis backend conformance suite and the whole test suite against
# a disposable Redis container, removed afterwards.
set -eu
runtime=${CONTAINER_RUNTIME:-docker}
image=${REDIS_IMAGE:-redis:7-alpine@sha256:7f7d30b7fdd09467bac58198a1f166dd69789d348d4fe859cccb20e0cf287fbe}
probes=50
container=

cleanup() {
  if [ -n "$container" ]; then
    "$runtime" rm --force "$container" >/dev/null 2>&1 || true
  fi
}

# A probe is ready only on PONG: redis-cli also exits 0 for error replies.
# The timeout keeps a server that accepts connections without answering from
# blocking the script.
ready() {
  reply=$("$runtime" exec "$container" timeout 2 redis-cli ping 2>/dev/null) || return 1
  [ "$reply" = PONG ]
}

trap cleanup EXIT
trap 'exit 130' INT
trap 'exit 143' TERM
container=$("$runtime" run --rm --detach --name "goqueuekiq-test-redis-$$" \
  --publish 127.0.0.1::6379 "$image")

attempt=1
until ready; do
  if [ "$attempt" -ge "$probes" ]; then
    # Container and probe output may hold credentials, so report only the state.
    state=$("$runtime" inspect --format '{{.State.Status}}' "$container" 2>/dev/null) || state=removed
    echo "Redis did not answer PING after $probes probes (container state: $state); tests were not run." >&2
    exit 1
  fi
  attempt=$((attempt + 1))
  sleep 0.2
done

port=$("$runtime" port "$container" 6379/tcp | head -n 1 | sed 's/.*://')
KIQ_TEST_REDIS_URL="redis://127.0.0.1:$port/0" go test -race -count=1 ./...
