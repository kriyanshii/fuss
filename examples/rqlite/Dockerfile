FROM golang:1.27.2-bookworm AS build
RUN git clone --depth 1 --branch v10.10.0 https://github.com/rqlite/rqlite /tmp/fuss-rqlite-src \
 && cd /tmp/fuss-rqlite-src \
 && test "$(git rev-parse HEAD)" = e52b6e5cc33864d30ff67526053c3a51c791724b \
 && go build -o /tmp/rqlited ./cmd/rqlited
RUN GOBIN=/tmp go install github.com/kriyanshii/fuss@v1.0.0

FROM debian:bookworm-slim
RUN apt-get update && apt-get install -y --no-install-recommends procps curl python3 ca-certificates \
 && rm -rf /var/lib/apt/lists/*
COPY --from=build /tmp/rqlited /tmp/fuss /tmp/
WORKDIR /work
COPY *.sh *.py rqlite-snapshot-*.yaml examples/rqlite/
ENTRYPOINT ["/tmp/fuss"]
