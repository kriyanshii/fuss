#!/bin/sh
# Build the stdlib garageworker into examples/garage/bin/.
set -eu
root=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
mkdir -p "$root/bin"
go build -o "$root/bin/garageworker" "$root/worker"
