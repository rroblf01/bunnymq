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
    -o /out/bunnymq ./cmd/bunnymq && \
    mkdir -p /out/data && chown -R 10001:10001 /out/data

FROM scratch

ARG VERSION=dev
ENV BUNNYMQ_DATA_DIR=/var/lib/bunnymq

COPY --from=build /out/bunnymq /bunnymq
COPY --from=build --chown=10001:10001 /out/data /var/lib/bunnymq

LABEL org.opencontainers.image.title="BunnyMQ" \
      org.opencontainers.image.description="Lightweight multi-protocol message broker" \
      org.opencontainers.image.source="https://github.com/rroblf01/bunnymq" \
      org.opencontainers.image.licenses="MIT" \
      org.opencontainers.image.version="$VERSION"

USER 10001:10001

EXPOSE 5672 5671 1883 8883 61613 61614 15672 15674 15675
VOLUME ["/var/lib/bunnymq"]

HEALTHCHECK --interval=30s --timeout=3s --start-period=5s --retries=3 \
  CMD ["/bunnymq", "healthcheck"]

ENTRYPOINT ["/bunnymq"]
CMD ["serve"]
