# SPDX-License-Identifier: LGPL-2.1-or-later
FROM ubuntu:22.04

ARG DEBIAN_FRONTEND=noninteractive

# Runtime dependencies for the Ceph Reef v18.2.5 transition daemon build on Ubuntu 22.04.
# Private RGW/SAL implementation is linked into the transition daemon; only Reef's librados
# and libceph-common are copied alongside it.
RUN apt-get update \
    && apt-get install -y --no-install-recommends \
       ca-certificates \
       libblkid1 \
       libcurl4 \
       libexpat1 \
       libfmt8 \
       libicu70 \
       libldap-2.5-0 \
       liblua5.4-0 \
       liblz4-1 \
       libsnappy1v5 \
       libsqlite3-0 \
       libssl3 \
       libthrift-0.16.0 \
       libudev1 \
       zlib1g \
    && rm -rf /var/lib/apt/lists/*

RUN groupadd -g 10001 tiering && useradd -u 10001 -g 10001 -M -s /usr/sbin/nologin tiering

COPY artifact/rgw-tier-transitiond /opt/rgw-tier-transitiond/bin/rgw-tier-transitiond
COPY artifact/librados.so.2 /opt/rgw-tier-transitiond/lib/librados.so.2
COPY artifact/libceph-common.so.2 /opt/rgw-tier-transitiond/lib/libceph-common.so.2

ENV LD_LIBRARY_PATH=/opt/rgw-tier-transitiond/lib

USER 10001:10001

ENTRYPOINT ["/opt/rgw-tier-transitiond/bin/rgw-tier-transitiond"]
CMD ["--config", "/opt/rgw-tiering/transition/config.json"]
