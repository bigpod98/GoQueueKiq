# Source and container builds

## Source and module access

The client and worker use the Go module `github.com/bigpod98/GoQueueKiq`.
Use Git and Go 1.25 or newer. To try the server and worker together, follow
the [quick start](../README.md#quick-start).

For private repository access, authenticate Git with a GitHub credential
helper. Include `github.com/bigpod98/GoQueueKiq` in `GOPRIVATE` so Go
fetches the module directly. Keep credentials out of module and clone URLs.
If the repository becomes public, no private access configuration is needed.

From another Go module, use a commit from this repository or an available
release tag. This example resolves the current tip of `main` and records its
version in the consumer’s `go.mod`.

```sh
version=main
go get "github.com/bigpod98/GoQueueKiq/client@$version" "github.com/bigpod98/GoQueueKiq/worker@$version"
go list -m github.com/bigpod98/GoQueueKiq
```

When updating an existing application, change all GoQueueKiq imports together
and run `go mod tidy` and your tests. Go treats different module paths as
distinct packages. Remote producers and workers still use the same
[HTTP API](../api/http.md). Trusted processes can also
[embed the engine](design.md#deployment-modes).
Consult the [design](design.md) for storage layout and upgrade requirements
before changing the server version.

## Local container image

Run these commands from a checkout on a Linux/amd64 Docker host.

```sh
make check-image IMAGE_TAG=local VERSION=local
docker run --rm --network none goqueuekiq-kiqd:local --version
```

The [packaging guide](packaging.md) covers the included notices and how to
verify them. The build workflow tests the image locally. It does not publish
images, create releases or deploy services.

## Runtime contract

The Dockerfile uses `FROM scratch`, UID/GID `65532:65532`, the
static `kiqd` and `kiq` binaries, and CA roots for outbound TLS. There is no
shell or package manager. The default entrypoint is `/usr/local/bin/kiqd`,
listening on `0.0.0.0:7480`; pass its documented `--long-options` as container
arguments or use the `KIQ_*` variables in
[`kiqd.env.example`](../configs/kiqd.env.example).
Provide the credentials JSON as a read-only runtime mount readable by UID
65532 and configure `--credentials /path/to/credentials.json`; never bake it
into an image. Configure Redis with `KIQ_REDIS_URL` at runtime. Exposing a
port, arranging TLS ingress, mounting secrets, and deployment are operator
steps outside publication.

`GET /healthz` returns 204 for liveness; `GET /readyz` returns 204 only when
storage responds (otherwise 503). They are unauthenticated. Probe them from
outside the container; scratch has no curl and the image defines no Docker
`HEALTHCHECK`. The `kiq` CLI can be selected with
`--entrypoint /usr/local/bin/kiq`. Docker stop sends SIGTERM and kiqd drains
HTTP requests for up to 15 seconds; allow sufficient runtime stop grace.
