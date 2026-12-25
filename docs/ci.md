# GitHub Actions and local checks

[Build](../.github/workflows/build.yml) runs on pushes to `main`, pull
requests and manual dispatch. The workflow uses GitHub-hosted Linux runners
with read-only source access. It needs no registry or deployment credentials.

The first job runs offline script tests, `make check` and the Redis-backed
race tests. The image job runs after those checks pass. It builds the scratch
image and verifies the [packaged notices](packaging.md), user, entrypoint and
command versions.

## Run locally

Use Go 1.25 or newer, Make, a C compiler for the race detector, Python 3 and
Docker. Run from the repository root with `KIQ_TEST_REDIS_URL` unset.
The image check targets Linux/amd64.

```sh
python3 scripts/test-test-redis.py
make check
make test-redis
make check-image IMAGE_TAG=ci
```

`make test-redis` waits for its disposable Redis to answer `PING` with `PONG`.
After 50 failed probes it reports the container state, removes the container,
and exits with an error without running tests. It does not print container
output, which could hold credentials from a custom `REDIS_IMAGE`.

## Reviewing and updating build pins

Review upstream fixes before a release and when security updates land. Moving
a tag does not update a pin. Include the old and new versions, the upstream
changes reviewed, and the verification results in the pull request.

1. Review the upstream checkout release and its changes, including
   `dist/index.js`. Pin both checkout steps using the full commit SHA.
   For an annotated tag use the commit from the `^{}` line.

   ```sh
   git ls-remote --tags https://github.com/actions/checkout.git 'v4.4.0' 'v4.4.0^{}'
   ```

2. Review the image changes on Docker Hub and check that each candidate
   still supports the required builder platforms. Copy the **top-level
   index digest** to preserve multi-platform builds. Keep the tag for
   readability and inspect the resulting `tag@sha256:…` reference again.

   ```sh
   docker buildx imagetools inspect golang:1.25-bookworm
   docker buildx imagetools inspect redis:7-alpine
   docker buildx imagetools inspect docker/dockerfile:1
   ```

   Keep Go aligned in `build.yml` and `Dockerfile`. Update Redis in
   `build.yml` and `scripts/test-redis.sh`, and the frontend in the Dockerfile
   `# syntax` directive. Follow the [packaging checks](packaging.md) when
   changing the build inputs.

3. Repeat the local checks above from a clean checkout before merging.
