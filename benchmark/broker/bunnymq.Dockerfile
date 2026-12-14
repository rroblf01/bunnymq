# BUNNYMQ_IMAGE picks the BunnyMQ build: the published image by default, or a
# local one (run.sh builds bunnymq:local from this repository).
ARG BUNNYMQ_IMAGE=ghcr.io/rroblf01/bunnymq:latest
FROM ${BUNNYMQ_IMAGE}
