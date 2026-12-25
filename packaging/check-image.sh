#!/bin/sh
# Inspect the final Linux/amd64 image without requiring a shell in scratch.
set -eu
runtime=$1 image=$2 version=$3
tmp=$(mktemp -d)
cid=
cleanup() {
    if [ -n "$cid" ]; then "$runtime" rm "$cid" >/dev/null; fi
    rm -rf "$tmp"
}
trap cleanup EXIT

config=$("$runtime" image inspect --format '{{.Config.User}} {{json .Config.Entrypoint}}' "$image")
test "$config" = '65532:65532 ["/usr/local/bin/kiqd"]'
cid=$("$runtime" create --pull never "$image")
"$runtime" cp "$cid:/usr/share/licenses/GoQueueKiq/." "$tmp"
"$runtime" cp "$cid:/etc/ssl/certs/ca-certificates.crt" "$tmp"
cmp LICENSE "$tmp/LICENSE"
(cd "$tmp" && sha256sum --check) < packaging/SHA256SUMS
server=$("$runtime" run --rm --pull never --network none "$image" --version)
cli=$("$runtime" run --rm --pull never --network none --entrypoint /usr/local/bin/kiq "$image" --version)
test "$server" = "kiqd $version"
test "$cli" = "kiq $version"
