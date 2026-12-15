# Minimal single-image mover for kube-migrate nativeCopier.
# Provides rsync >= 3.2.0 and the static kube-migrate-mover wrapper.
FROM --platform=$BUILDPLATFORM golang:1.26.10-alpine AS builder
WORKDIR /src
COPY go.mod go.sum ./
COPY internal/filesystem ./internal/filesystem
COPY internal/moverproto ./internal/moverproto
COPY tools/kube-migrate-mover ./tools/kube-migrate-mover
ARG TARGETOS
ARG TARGETARCH
RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -ldflags='-s -w' -o /out/kube-migrate-mover ./tools/kube-migrate-mover

FROM alpine:3.21
RUN apk add --no-cache rsync && mkdir -p /source /dest /run/km-work /run/km-tls
COPY --from=builder /out/kube-migrate-mover /usr/local/bin/kube-migrate-mover
LABEL io.kube-migrate.protocol="4"
LABEL io.kube-migrate.transport="mtls"
ENTRYPOINT ["/usr/local/bin/kube-migrate-mover"]
