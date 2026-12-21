# syntax=docker/dockerfile:1

FROM --platform=$BUILDPLATFORM golang:1.27.2-bookworm AS builder

WORKDIR /src

COPY go.mod go.sum ./
RUN go mod download

COPY *.go ./
COPY history ./history
COPY internal ./internal
COPY pkg ./pkg
COPY proxy ./proxy

ARG TARGETOS
ARG TARGETARCH
ARG VERSION=dev

RUN CGO_ENABLED=0 GOOS=${TARGETOS} GOARCH=${TARGETARCH} \
    go build -trimpath -mod=readonly -ldflags="-s -w -X main.version=${VERSION}" -o /out/fuss .

FROM debian:bookworm-slim

RUN apt-get update \
    && apt-get install -y --no-install-recommends \
        fuse3 \
        ca-certificates \
        bash \
        curl \
        jq \
        procps \
    && rm -rf /var/lib/apt/lists/* \
    && if grep -qE '^user_allow_other$' /etc/fuse.conf 2>/dev/null; then \
        true; \
       elif grep -qE '^#[[:space:]]*user_allow_other[[:space:]]*$' /etc/fuse.conf 2>/dev/null; then \
        sed -i -E 's/^#[[:space:]]*user_allow_other[[:space:]]*$/user_allow_other/' /etc/fuse.conf; \
       else \
        echo 'user_allow_other' >> /etc/fuse.conf; \
       fi

COPY --from=builder /out/fuss /usr/local/bin/fuss

LABEL org.opencontainers.image.source="https://github.com/kriyanshii/fuss" \
      org.opencontainers.image.description="Zero-root fault injection and Porcupine linearizability testing for unmodified distributed binaries, with rootless Linux crashfs FUSE support" \
      org.opencontainers.image.licenses="MIT"

WORKDIR /work
ENTRYPOINT ["/usr/local/bin/fuss"]
CMD ["-h"]
