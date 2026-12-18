FROM alpine:3.25
# Upgrade first: apk add leaves the base layer's packages as the tag has them.
RUN apk upgrade --no-cache \
 && apk add --no-cache bash \
      coreutils grep sed gawk findutils diffutils procps-ng lsof file xxd \
      perl python3 curl jq make tar gzip unzip \
 && adduser -D -u 1000 sandbox
ENV HOME=/home/sandbox
USER sandbox
