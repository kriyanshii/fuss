#!/bin/sh
# Build the stdlib rustfsworker into examples/rustfs/bin/.
set -eu
root=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
mkdir -p "$root/bin"
go build -o "$root/bin/rustfsworker" "$root/worker"
