FROM alpine:3.25
# apk add installs new packages but leaves the base layer's as the tag shipped them.
RUN apk upgrade --no-cache \
 && apk add --no-cache bash \
      coreutils grep sed gawk findutils diffutils procps-ng lsof file xxd \
      perl python3 curl jq make tar gzip unzip \
 && adduser -D -u 1000 sandbox
USER sandbox
