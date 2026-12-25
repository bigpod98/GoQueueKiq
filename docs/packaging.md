# License notices for kiqd and kiq

The scratch image includes the following files under
`/usr/share/licenses/GoQueueKiq/`. Set `image` to the local image name or digest
and copy the files to a new directory without starting the server.

```sh
cid=$(docker create --pull never "$image")
docker cp "$cid:/usr/share/licenses/GoQueueKiq" ./licenses
docker rm "$cid"
```

| File | Applies to | Contents |
| --- | --- | --- |
| `LICENSE` | Both commands | GoQueueKiq MIT license |
| `Go.txt` | Both commands | Go runtime, standard library, vendored Go packages, patent grant and embedded notices |
| `kiqd.txt` | Server only | Linked go-redis and x/sys (BSD), xxhash and atomic (MIT), with versions |
| `ca-certificates.txt` | Image CA bundle only | Debian package version, Mozilla attribution, MPL 2.0 and source archive URL |

There is currently no binary archive release job. `make build` and the Windows
cross-build produce development and test outputs. For an archive of the exact
image binaries, include the files above for every component shipped. A CLI-only
archive needs just `LICENSE` and `Go.txt`. Add `kiqd.txt` when shipping the server
and the CA notice only when shipping the bundle. Review a different build,
platform or worker against its own linked code before distributing it.

## Checking and updating the Linux/amd64 package

Run `make check-image IMAGE_TAG=notice-check VERSION=notice-check` on a local
Linux/amd64 Docker host. This builds without publishing, checks the final MIT
file against the repository and the other notices and CA bundle against
[reviewed checksums](../packaging/SHA256SUMS), verifies the non-root identity
and entrypoint, and runs both version commands with networking disabled.

Review the following when Go, modules, build flags, the target or the
[builder pin](ci.md) changes.

1. [Notice generation](../packaging/notices.sh) runs offline after linking.
   It compares `go version -m` for both executables and the installed Debian
   CA package version to [the inventory](../packaging/components). Review any
   diff before updating it. Check module licenses in the selected module
   directories, Go's `LICENSE`, `PATENTS` and `src/vendor/modules.txt`, and
   the Mozilla section of Debian's `ca-certificates` copyright file. Confirm
   the source link still serves the matching `mozilla/certdata.txt`.
2. Check embedded notices in compiled files as well. In the pinned builder, run
   `CGO_ENABLED=0 go list -deps ./cmd/kiq ./cmd/kiqd` and repeat the build without
   `-s -w`. Check `go tool nm` and `readelf --debug-dump=decodedline` for
   retained data and inlined code. For example, go-redis v9.22.0 contributes
   `hashtag.Present`, while the CRC table and `internal.Once` methods are
   absent. Recheck these boundaries when updating the package.
3. Adjust the generator for changed notices and artifact scopes. Build with
   `make image IMAGE_TAG=notice-check`, set `image=goqueuekiq-kiqd:notice-check`
   and inspect the files above. Before removing the container, also run
   `docker cp "$cid:/etc/ssl/certs/ca-certificates.crt" ./licenses/` with
   a fresh extraction directory. Compare full texts against the inputs,
   then update the checksums and verify the image again.

   ```sh
   (cd licenses && sha256sum Go.txt kiqd.txt ca-certificates.txt ca-certificates.crt) > packaging/SHA256SUMS
   make check-image IMAGE_TAG=notice-check VERSION=notice-check
   ```
