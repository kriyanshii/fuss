#!/bin/sh
# Replace this shell with vaults3 so power_cut kills the server.
# The node data directory becomes cwd, so VaultS3 does not pick up a
# configs/vaults3.yaml from the directory fuss was started in.
# Arguments: $1 data directory, $2 binary from fuss (${binary} / -target).
set -eu
data_dir=${1:?node data directory}
passed=${2:-}
binary=${passed:-}
if [ -z "$binary" ] || [ ! -x "$binary" ]; then
  binary=${VAULTS3_BIN:-}
fi
if [ -z "$binary" ] || [ ! -x "$binary" ]; then
  echo "examples/vaults3: set VAULTS3_BIN to an executable vaults3 binary and pass -target \"\$VAULTS3_BIN\"." >&2
  echo "From a VaultS3 checkout at 1794fa5c:" >&2
  echo "  GOOS=linux GOARCH=arm64 CGO_ENABLED=0 go build -o \"\$VAULTS3_BIN\" ./cmd/vaults3" >&2
  exit 1
fi
cd "$data_dir"
exec "$binary"
