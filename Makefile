GO ?= go
VERSION ?= 0.1.0
COMMIT ?= $(shell git rev-parse --short=12 HEAD 2>/dev/null || echo unknown)
BUILD_TIME ?= $(shell date -u +%Y-%m-%dT%H:%M:%SZ)
COMMIT := $(COMMIT)
BUILD_TIME := $(BUILD_TIME)
LDFLAGS = -s -w -X 'main.version=$(VERSION) (commit=$(COMMIT) built=$(BUILD_TIME))'

.PHONY: build images mover-images assets test test-integration test-bundled e2e check release bundle

# Supplied once on the build host; no tool downloads occur during migration.
IMAGE_ARCHIVE_DIR ?= $(CURDIR)/bin/images
DOCKER_HUB_MIRROR ?=
BUILD_ARCH ?= $(shell $(GO) env GOARCH)
MOVER_IMAGE = docker.io/hardys99/kube-migrate-mover:v0.4.0

build: assets
	CGO_ENABLED=0 GOOS=linux GOARCH=$(BUILD_ARCH) GOAMD64=v1 $(GO) build -buildvcs=false -tags bundled -trimpath -ldflags "$(LDFLAGS)" -o bin/kube-migrate .

images: mover-images
	$(GO) run ./tools/embed-tools --fetch-images --image-archive-dir '$(IMAGE_ARCHIVE_DIR)' --docker-hub-mirror '$(DOCKER_HUB_MIRROR)'

mover-images:
	mkdir -p '$(IMAGE_ARCHIVE_DIR)'
	docker buildx build --platform linux/amd64 --tag '$(MOVER_IMAGE)' --load -f tools/kube-migrate-mover/Dockerfile .
	docker image save --output '$(IMAGE_ARCHIVE_DIR)/image-mover-amd64.tar' '$(MOVER_IMAGE)'
	docker buildx build --platform linux/arm64 --tag '$(MOVER_IMAGE)' --load -f tools/kube-migrate-mover/Dockerfile .
	docker image save --output '$(IMAGE_ARCHIVE_DIR)/image-mover-arm64.tar' '$(MOVER_IMAGE)'
	$(GO) run ./tools/embed-tools --stamp-mover-images --image-archive-dir '$(IMAGE_ARCHIVE_DIR)'

assets:
	$(GO) run ./tools/embed-tools --image-archive-dir '$(IMAGE_ARCHIVE_DIR)'

test:
	$(GO) test -race ./...

test-integration:
	$(GO) test -race -tags=integration ./...

test-bundled: assets
	$(GO) test -race -tags=bundled,integration ./...

# Compile only. The standalone test runs against an explicit cluster and release binary.
e2e:
	CGO_ENABLED=0 GOOS=linux GOARCH=$(BUILD_ARCH) GOAMD64=v1 $(GO) test -c -tags=e2e -trimpath -ldflags '-s -w' -o bin/kube-migrate-e2e-linux-$(BUILD_ARCH) ./tools/e2e

check:
	@files="$$(gofmt -l main.go cmd internal tools)"; test -z "$$files" || { printf 'Run gofmt on:\n%s\n' "$$files"; exit 1; }
	$(GO) vet ./...

release: assets
	CGO_ENABLED=0 GOOS=linux GOARCH=amd64 GOAMD64=v1 $(GO) build -buildvcs=false -tags bundled -trimpath -ldflags "$(LDFLAGS)" -o bin/kube-migrate-linux-amd64 .
	CGO_ENABLED=0 GOOS=linux GOARCH=arm64 $(GO) build -buildvcs=false -tags bundled -trimpath -ldflags "$(LDFLAGS)" -o bin/kube-migrate-linux-arm64 .
	$(GO) run ./tools/check-bundle --single-files --version '$(VERSION)' --commit '$(COMMIT)' --built '$(BUILD_TIME)'

bundle: release
	$(GO) run ./tools/check-bundle --version '$(VERSION)' --commit '$(COMMIT)' --built '$(BUILD_TIME)'
