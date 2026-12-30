# syntax=docker/dockerfile:1
#
# s3-toolbox: aria2c + s5cmd + lbzip2 + awscli on Ubuntu 26.04 LTS.
#
#   docker build -t s3-toolbox .
#   docker run --rm -it s3-toolbox                          # shell
#   docker run --rm s3-toolbox s5cmd ls s3://bucket/        # one tool, directly
#   docker run --rm -v "$PWD:/data" s3-toolbox aria2c URL   # with a working dir
#
# The build stage uses Ubuntu 26.04's own Go toolchain (golang-go 1.26), so the
# binary is compiled with the same toolchain as the target release. Dependencies
# are vendored, so the build needs no Go module downloads.

FROM ubuntu:26.04 AS build

ARG DEBIAN_FRONTEND=noninteractive
ARG S5CMD_VERSION=2.3.0-fork

RUN apt-get update && \
    apt-get install -y --no-install-recommends ca-certificates golang-go && \
    rm -rf /var/lib/apt/lists/*

WORKDIR /src
COPY . .

RUN CGO_ENABLED=0 go build -mod=vendor -trimpath -buildvcs=false \
        -ldflags "-s -w -X github.com/peak/s5cmd/v2/version.Version=${S5CMD_VERSION}" \
        -o /out/s5cmd . && \
    /out/s5cmd version

FROM ubuntu:26.04

ARG DEBIAN_FRONTEND=noninteractive

# aria2, lbzip2 and awscli (AWS CLI v2) all live in universe, which the
# official Ubuntu images enable by default.
LABEL org.opencontainers.image.title="s3-toolbox" \
      org.opencontainers.image.description="aria2, s5cmd, lbzip2 and awscli on Ubuntu 26.04 LTS"

RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        aria2 \
        awscli \
        ca-certificates \
        lbzip2 \
        tzdata && \
    rm -rf /var/lib/apt/lists/*

COPY --from=build /out/s5cmd /usr/local/bin/s5cmd

WORKDIR /data
CMD ["bash"]
