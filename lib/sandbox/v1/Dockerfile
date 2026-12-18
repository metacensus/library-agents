FROM alpine:3.25
# Upgrade first: apk add leaves the base layer's packages as the tag has them.
RUN apk upgrade --no-cache \
 && apk add --no-cache bash \
      coreutils grep sed gawk findutils diffutils procps-ng lsof file xxd \
      perl python3 curl jq make tar gzip unzip \
 && adduser -D -u 1000 sandbox
# HOME, like /tmp and /workspace, is a volume the pod mounts: the image holds
# no state a command writes, so it runs on a read-only root.
ENV HOME=/home/sandbox
USER sandbox
