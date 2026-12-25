# syntax=docker/dockerfile:1

# The cluster's node: k3s, with what the kata-fc runtime class needs of it.
FROM alpine:3.25@sha256:deacde40308b959536d03736c06b3d40e090189155a25fe244ec5c606cf9dc2e AS tools
RUN apk add --no-cache device-mapper-static e2fsprogs

FROM rancher/k3s:v1.37.4-k3s1@sha256:df13d70f3ae9f8b4fc60516ef6c78d6f7da7367e41016611ed9a7f2e9b804f9a
# What containerd's devmapper snapshotter runs.
COPY --from=tools /lib/ /lib/
COPY --from=tools /usr/lib/ /usr/lib/
COPY --from=tools /usr/sbin/dmsetup.static /bin/dmsetup
COPY --from=tools /sbin/mke2fs /bin/mkfs.ext4
COPY --chmod=755 <<'EOF' /bin/entrypoint
#!/bin/sh
# Kata's shim fails without a syslog.
syslogd
# A privileged container's /dev has no /dev/mapper links, nor a /dev/dm-N for
# the thin devices containerd makes once it starts.
dmsetup mknodes
major=$(awk '$2 == "device-mapper" { print $1 }' /proc/devices)
for minor in $(seq 0 255); do mknod "/dev/dm-$minor" b "$major" "$minor" 2>/dev/null; done
exec /bin/k3s "$@"
EOF
ENTRYPOINT ["/bin/entrypoint"]
