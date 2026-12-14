FROM alpine:3.24
RUN apk add --no-cache bash \
      coreutils grep sed gawk findutils diffutils procps-ng lsof file xxd \
      perl python3 curl jq make tar gzip unzip \
 && adduser -D -u 1000 sandbox
USER sandbox
