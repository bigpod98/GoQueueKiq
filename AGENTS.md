# Repository guidance

- Read `docs/design.md` before changing semantics and keep `api/http.md`
  current with every route, field, or error code change.
- Trusted workers and producers may embed the engine via server.LocalClient.
  Keep all queue policy in the engine. Remote clients use kiqd over HTTP
  only; external workers must need only outbound connections.
- Backends hold no policy: the engine (`server/engine.go`) supplies IDs,
  times, deadlines, and retry decisions. Every backend must pass
  `backend/backendtest`; extend that suite when adding backend behavior and
  keep the memory and Redis backends equivalent.
- Redis transitions are single Lua scripts in
  `backend/redisbackend/scripts.go`. Keep every key under the prefix so the
  default hash tag keeps them in one cluster slot. Never store signed URLs
  or credentials in job args or examples.
- When changing the Redis backend, run `make test-redis`. Run `make check`
  before committing; it also cross-builds for Windows, which workers must
  keep supporting.
- Prefer the standard library. go-redis is the approved Redis client; get
  explicit user approval before adding any other dependency, presenting its
  maintainer, purpose, and alternatives.
- Delivery is at least once. Document any change to retry, lease, unique
  key, or cancellation behavior in `docs/design.md`.
- Hosted on GitHub at `github.com/bigpod98/GoQueueKiq`. Build and
  publication are separate from deployment; use plain Kubernetes YAML, not
  Kustomize, when manifests are added.
- Document commands with `--long-options` for words.
