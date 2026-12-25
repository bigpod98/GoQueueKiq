.PHONY: help build check test test-redis fmt image check-image dev-kiqd

CONTAINER_RUNTIME ?= docker
IMAGE_PREFIX ?= goqueuekiq
IMAGE_TAG ?= dev
VERSION ?= dev

help:
	@echo "build        Build kiqd, kiq, and the example worker into build/"
	@echo "check        Check formatting, vet, run unit tests, and build (also for Windows)"
	@echo "test         Run tests that need no external services"
	@echo "test-redis   Run the backend conformance suite against disposable Redis"
	@echo "fmt          Format Go sources"
	@echo "image        Build the local kiqd container image"
	@echo "check-image  Build and inspect the Linux/amd64 image and its notices"
	@echo "dev-kiqd     Run kiqd on 127.0.0.1:7480 with the memory backend"

build:
	go build -ldflags="-X main.version=$(VERSION)" -o build/ ./cmd/... ./examples/...

check:
	@test -z "$$(gofmt -l .)" || (echo "Run make fmt to format Go sources"; exit 1)
	go vet ./...
	$(MAKE) test
	$(MAKE) build
	GOOS=windows GOARCH=amd64 CGO_ENABLED=0 go build -o build/windows/ ./cmd/... ./examples/...

test:
	go test -race ./...

test-redis:
	CONTAINER_RUNTIME=$(CONTAINER_RUNTIME) REDIS_IMAGE=$(REDIS_IMAGE) scripts/test-redis.sh

fmt:
	gofmt -w .

image:
	$(CONTAINER_RUNTIME) build --build-arg VERSION=$(VERSION) --tag $(IMAGE_PREFIX)-kiqd:$(IMAGE_TAG) .

check-image: image
	sh packaging/check-image.sh "$(CONTAINER_RUNTIME)" "$(IMAGE_PREFIX)-kiqd:$(IMAGE_TAG)" "$(VERSION)"

dev-kiqd:
	@set -e; go run ./scripts/devcredentials; \
	trap 'rm -f .kiq-dev/token .kiq-dev/credentials.json; rmdir .kiq-dev' EXIT; \
	trap 'exit 130' INT; trap 'exit 143' TERM; \
	go run ./cmd/kiqd --listen 127.0.0.1:7480 --backend memory --credentials .kiq-dev/credentials.json
