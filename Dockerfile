# syntax=docker/dockerfile:1
FROM --platform=$BUILDPLATFORM golang:1.27-alpine AS build

WORKDIR /src
COPY go.mod ./
COPY . .

ARG TARGETOS=linux
ARG TARGETARCH
ARG VERSION=dev

RUN CGO_ENABLED=0 GOOS=$TARGETOS GOARCH=$TARGETARCH \
    go build -trimpath -buildvcs=false \
    -ldflags="-s -w -buildid= -X main.version=$VERSION" \
    -o /out/rootfs/usr/local/bin/bunnymq ./cmd/bunnymq

# Lay the image out like the official RabbitMQ image: the tools on PATH, the
# rabbitmq user (999), /etc/rabbitmq and the /var/lib/rabbitmq volume. Every
# tool, and /bin/sh for string-form healthchecks, is the same binary.
RUN set -eux; \
    cd /out/rootfs; \
    for tool in rabbitmq-server rabbitmqctl rabbitmq-diagnostics rabbitmq-plugins \
                rabbitmq-queues rabbitmq-upgrade docker-entrypoint.sh curl; do \
        ln -s bunnymq usr/local/bin/$tool; \
    done; \
    mkdir -p bin etc/rabbitmq/conf.d var/lib/rabbitmq/bunnymq tmp var/tmp; \
    ln -s /usr/local/bin/bunnymq bin/sh; \
    ln -s /usr/local/bin/bunnymq bunnymq; \
    printf 'root:x:0:0:root:/root:/bin/sh\nrabbitmq:x:999:999:RabbitMQ:/var/lib/rabbitmq:/bin/sh\n' > etc/passwd; \
    printf 'root:x:0:\nrabbitmq:x:999:\n' > etc/group; \
    chown -R 999:999 etc/rabbitmq var/lib/rabbitmq; \
    chmod 1777 etc/rabbitmq etc/rabbitmq/conf.d var/lib/rabbitmq tmp var/tmp

FROM scratch

ARG VERSION=dev
ENV PATH=/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin \
    HOME=/var/lib/rabbitmq \
    RABBITMQ_DATA_DIR=/var/lib/rabbitmq \
    BUNNYMQ_DATA_DIR=/var/lib/rabbitmq/bunnymq

COPY --from=build /out/rootfs/ /

LABEL org.opencontainers.image.title="BunnyMQ" \
      org.opencontainers.image.description="Lightweight multi-protocol message broker, a drop-in replacement for the RabbitMQ image" \
      org.opencontainers.image.source="https://github.com/rroblf01/bunnymq" \
      org.opencontainers.image.licenses="MIT" \
      org.opencontainers.image.version="$VERSION"

# Like the official image, the entrypoint starts as root, hands the volume to
# the rabbitmq user and drops privileges before starting the broker.
EXPOSE 5672 5671 5552 5551 1883 8883 61613 61614 15672 15674 15675 15692
VOLUME ["/var/lib/rabbitmq"]

HEALTHCHECK --interval=30s --timeout=5s --start-period=5s --retries=3 \
  CMD ["rabbitmq-diagnostics", "-q", "ping"]

ENTRYPOINT ["docker-entrypoint.sh"]
CMD ["rabbitmq-server"]
