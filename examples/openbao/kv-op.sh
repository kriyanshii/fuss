#!/bin/sh
# One exec_op against OpenBao KV v2 at secret/data/<key>.
# Reads exit 1 on failure or timeout. Mutating writes exit 1 on definite
# pre-connect / pre-commit rejections and exit ${FUSS_INFO_EXIT_CODE:-120}
# with one stderr tag when the outcome is indeterminate.
set -eu
INFO_EXIT="${FUSS_INFO_EXIT_CODE:-120}"
export FUSS_INFO_EXIT_CODE="$INFO_EXIT"
exec python3 "$(dirname "$0")/kv_op.py" "$@"
