# syntax=docker/dockerfile:1

# The library's sidecar image with this module's worker. Built from the
# repository's root, which go.mod's replace reaches.
ARG SIDECAR_IMAGE
FROM --platform=$BUILDPLATFORM golang:1.27.5-alpine AS buildstage
WORKDIR /src/e2e/plugin
ARG TARGETOS TARGETARCH
COPY . /src
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -o /bin/worker ./cmd/sidecar

FROM ${SIDECAR_IMAGE}
COPY --from=buildstage /bin/worker /bin/worker
