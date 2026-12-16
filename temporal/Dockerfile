# syntax=docker/dockerfile:1
# Two images from one build of the `bench` binary (cmd/bench):
#   engine  the Temporal server image, plus the benchmark's SDK worker;
#           engine/start.sh starts every process
#   tools   Temporal's admin-tools image (temporal-sql-tool and the schema),
#           plus the load generator, samplers and report
ARG TEMPORAL_VERSION=1.32.1

FROM golang:1.27 AS build
WORKDIR /src
COPY go.mod go.sum ./
RUN --mount=type=cache,target=/go/pkg/mod go mod download
COPY chain ./chain
COPY cmd ./cmd
RUN --mount=type=cache,target=/go/pkg/mod --mount=type=cache,target=/root/.cache/go-build \
    CGO_ENABLED=0 go build -trimpath -o /out/bench ./cmd/bench

FROM temporalio/server:${TEMPORAL_VERSION} AS engine
# Root, so start.sh can write the per-process samples to the shared volume.
USER root
COPY --from=build /out/bench /usr/local/bin/bench
ENTRYPOINT ["/bin/sh", "/etc/temporal/bench/start.sh"]

FROM temporalio/admin-tools:${TEMPORAL_VERSION} AS tools
USER root
COPY --from=build /out/bench /usr/local/bin/bench
WORKDIR /bench
