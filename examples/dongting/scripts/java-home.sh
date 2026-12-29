#!/bin/sh
# Resolve a native arm64 JDK 17. Never use the x86_64 Java 26 install.
set -eu

if [ -z "${JAVA_HOME:-}" ]; then
  echo "examples/dongting: set JAVA_HOME to a native arm64 JDK 17" >&2
  exit 1
fi
JAVA="$JAVA_HOME/bin/java"
if [ ! -x "$JAVA" ]; then
  echo "examples/dongting: JAVA_HOME has no java: $JAVA_HOME" >&2
  exit 1
fi
ver=$("$JAVA" -version 2>&1 | head -1)
case "$ver" in
  *17.*) ;;
  *)
    echo "examples/dongting: JAVA_HOME must be JDK 17, got: $ver" >&2
    exit 1
    ;;
esac
arch=$(file "$JAVA" 2>/dev/null || true)
case "$arch" in
  *x86_64*)
    echo "examples/dongting: refusing x86_64 Java: $JAVA" >&2
    exit 1
    ;;
esac
printf '%s\n' "$JAVA"
