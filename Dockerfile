# syntax=docker/dockerfile:1@sha256:572cebbc2b15e6f84c077742952674889cb63cd5e9b80abdffcbe587b6f19183

ARG GO_IMAGE=golang:1.25-bookworm@sha256:3b4a11519ad929d1e1d261a12cff056f0c85b735253d7d861346b9c6f8b36437

FROM --platform=$BUILDPLATFORM ${GO_IMAGE} AS build
ARG TARGETOS
ARG TARGETARCH
ARG VERSION=dev
WORKDIR /src
COPY go.* ./
RUN go mod download
COPY . .
RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -buildvcs=false -ldflags="-s -w -X main.version=${VERSION}" \
    -o /out/ ./cmd/kiqd ./cmd/kiq
RUN --network=none sh packaging/notices.sh

FROM scratch
ARG VERSION=dev
LABEL org.opencontainers.image.title="GoQueueKiq kiqd" \
    org.opencontainers.image.licenses="MIT" \
    org.opencontainers.image.version="${VERSION}"
COPY --from=build /etc/ssl/certs/ca-certificates.crt /etc/ssl/certs/ca-certificates.crt
COPY --from=build /out/kiqd /out/kiq /usr/local/bin/
COPY --from=build /out/licenses/ /usr/share/licenses/GoQueueKiq/
USER 65532:65532
ENV KIQ_LISTEN=0.0.0.0:7480
EXPOSE 7480
STOPSIGNAL SIGTERM
ENTRYPOINT ["/usr/local/bin/kiqd"]
