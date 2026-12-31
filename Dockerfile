# syntax=docker/dockerfile:1
#
# s3-toolbox: static s5cmd + aria2 + bzip2 on Alpine 3.25.
# Alpine has no lbzip2/pbzip2 package; bzip2 is the available compressor.
# aws-cli and Python are not installed: they were about 210 MB.
#
#   docker build -t s3-toolbox .
#   docker run --rm -it s3-toolbox
#   docker run --rm s3-toolbox s5cmd --no-sign-request ls s3://bucket/
#   docker run --rm -v "$PWD:/data" s3-toolbox aria2c URL
#
# Rescan:
#   docker run --rm -v /var/run/docker.sock:/var/run/docker.sock \
#     aquasec/trivy:0.58.1 image --scanners vuln s3-toolbox

FROM golang:1.27.5-alpine3.25 AS build

WORKDIR /src
COPY . .

RUN CGO_ENABLED=0 go build -mod=vendor -trimpath -buildvcs=false \
        -ldflags "-s -w -X github.com/peak/s5cmd/v2/version.Version=docker -X github.com/peak/s5cmd/v2/version.GitCommit=docker" \
        -o /out/s5cmd .

FROM alpine:3.25

LABEL org.opencontainers.image.title="s3-toolbox" \
      org.opencontainers.image.description="s5cmd, aria2 and bzip2 on Alpine Linux 3.25"

# Name busybox and musl explicitly. `apk add --upgrade` only upgrades
# packages on the command line, and the alpine:3.25 rootfs still ships
# busybox 1.38.0-r9 (CVE-2026-124747, CVE-2026-38753, CVE-2026-38755,
# CVE-2025-60876).
RUN apk add --no-cache --upgrade \
        busybox \
        musl \
        ca-certificates \
        aria2 \
        bzip2 \
    && rm -rf /var/cache/apk/*

COPY --from=build /out/s5cmd /usr/local/bin/s5cmd

WORKDIR /data
CMD ["sh"]
