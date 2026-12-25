# syntax=docker/dockerfile:1

# Built from the repository's root, which go.mod's replace reaches.
ARG SIDECAR_IMAGE
FROM --platform=$BUILDPLATFORM golang:1.27.5-alpine@sha256:8a75a689dd0c842764e6df05ff6d8a06fd2c2824f3668352f747bef28e6b39fa AS buildstage
WORKDIR /src/e2e/plugin
ARG TARGETOS TARGETARCH
COPY . /src
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} go build -o /bin/worker ./cmd/sidecar

FROM ${SIDECAR_IMAGE}
COPY --from=buildstage /bin/worker /bin/worker
