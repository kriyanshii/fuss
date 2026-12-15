#!/bin/sh
# One exec_op. put exits 0 only after AckPolicy_ALL. A transport timeout or
# an ack that never arrives exits ${FUSS_INFO_EXIT_CODE:-120}. A definite
# rejection before a confirmed ack exits 1. get prints the latest committed
# value, or nothing when the stream is absent, and exits 1 when the read
# cannot be confirmed.
set -eu
exec "${LIFTCLI:-/tmp/liftcli}" "$@"
