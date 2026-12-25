FROM alpine:3.25@sha256:deacde40308b959536d03736c06b3d40e090189155a25fe244ec5c606cf9dc2e
# Upgrade first: apk add leaves the base layer's packages as the digest has them.
RUN apk upgrade --no-cache \
 && apk add --no-cache bash \
      coreutils grep sed gawk findutils diffutils procps-ng lsof file xxd \
      perl python3 curl jq make tar gzip unzip poppler-utils \
 && adduser -D -u 1000 sandbox
ENV HOME=/home/sandbox
USER sandbox
