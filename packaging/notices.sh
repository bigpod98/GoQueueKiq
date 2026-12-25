#!/bin/sh
# Run in the pinned builder, after linking. Keep the three scopes separable.
set -eu
dest=/out/licenses
mkdir -p "$dest"
cp LICENSE "$dest/"
goroot=$(go env GOROOT)
cache=$(go env GOMODCACHE)

# Compare the actual binaries with the reviewed inputs, including replacements.
go version -m /out/kiq /out/kiqd > /tmp/buildinfo
awk '/^\/out\// {print $1, $2} $1 == "dep" || $1 == "=>" {print $1, $2, $3}' /tmp/buildinfo > /tmp/components
dpkg-query -W -f='ca-certificates ${Version}\n' ca-certificates >> /tmp/components
diff -u packaging/components /tmp/components

{
    echo "Go runtime and standard library ($(go env GOVERSION))"
    echo "Includes the following vendored packages under the same license and patent grant"
    for pkg in crypto net sys text; do
        vendor="$goroot/src/vendor/golang.org/x"
        cmp "$goroot/LICENSE" "$vendor/$pkg/LICENSE"
        cmp "$goroot/PATENTS" "$vendor/$pkg/PATENTS"
        grep "^# golang.org/x/$pkg " "$goroot/src/vendor/modules.txt"
    done
    cat "$goroot/LICENSE" "$goroot/PATENTS"
    echo
    case "$TARGETARCH" in
        amd64|386|arm)
            echo "runtime/memmove_${TARGETARCH}.s"
            sed '/^$/q; s|^// *||' "$goroot/src/runtime/memmove_${TARGETARCH}.s" ;;
    esac
    echo "crypto/internal/fips140/edwards25519/scalar.go"
    sed -n '/^\/\/ The field implementation/,/^$/s|^// *||p' "$goroot/src/crypto/internal/fips140/edwards25519/scalar.go"
    echo
    echo "math/log.go (logarithm constants)"
    sed -n '/Copyright (C) 1993/,/is preserved\./s|^// *||p' "$goroot/src/math/log.go"
} > "$dest/Go.txt"

{
    echo "External modules linked into kiqd"
    while read -r kind module version; do
        [ "$kind" = dep ] || continue
        echo
        echo "$module $version"
        dir="$cache/$module@$version"
        case "$module" in
            github.com/cespare/xxhash/v2) cat "$dir/LICENSE.txt" ;;
            github.com/redis/go-redis/v9) cat "$dir/LICENSE" ;;
            go.uber.org/atomic)
                sed -n '/^\/\/ Copyright/{s|^// ||;p;q;}' "$dir/string.go"
                cat "$dir/LICENSE.txt" ;;
            golang.org/x/sys) cat "$dir/LICENSE" "$dir/PATENTS" ;;
            *) echo "Review notices for $module" >&2; exit 1 ;;
        esac
    done < packaging/components
} > "$dest/kiqd.txt"

# Only Mozilla's data is shipped. Debian's update scripts stay in the builder.
{
    dpkg-query -W ca-certificates
    echo "Source (mozilla/certdata.txt) under MPL-2.0"
    echo "https://deb.debian.org/debian/pool/main/c/ca-certificates/ca-certificates_$(dpkg-query -W -f='${Version}' ca-certificates).tar.xz"
    sed -n '/^Files: mozilla\/certdata.txt/,$p' /usr/share/doc/ca-certificates/copyright
} > "$dest/ca-certificates.txt"
