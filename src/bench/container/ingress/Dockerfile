# SPDX-License-Identifier: LGPL-2.1-or-later
FROM ubuntu:22.04

ARG DEBIAN_FRONTEND=noninteractive
ARG REVISION=""

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
       libfmt8 \
       libssl3 \
    && rm -rf /var/lib/apt/lists/*

RUN groupadd -g 10001 tiering && useradd -u 10001 -g 10001 -M -s /usr/sbin/nologin tiering

COPY artifact/rgw-tiering-ingress /opt/rgw-tiering/bin/rgw-tiering-ingress
COPY artifact/librados.so.2 /opt/rgw-tiering/lib/librados.so.2
COPY artifact/libceph-common.so.2 /opt/rgw-tiering/lib/libceph-common.so.2

ENV PATH="/opt/rgw-tiering/bin:$PATH"
ENV LD_LIBRARY_PATH=/opt/rgw-tiering/lib

LABEL org.opencontainers.image.revision=$REVISION
LABEL io.ceph.release=reef-18.2.5

USER 10001:10001

ENTRYPOINT ["/opt/rgw-tiering/bin/rgw-tiering-ingress"]
CMD ["--config", "/etc/rgw-tiering/ingress.json"]
