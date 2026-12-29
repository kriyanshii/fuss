#!/bin/sh
# Build the stdlib siloworker into examples/silo/bin/.
set -eu
root=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
mkdir -p "$root/bin"
go build -o "$root/bin/siloworker" "$root/cmd/siloworker"
