#!/bin/sh
set -eu
root=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
if [ -z "${JAVA_HOME:-}" ]; then
  echo "examples/dongting: set JAVA_HOME to a native arm64 JDK 17" >&2
  exit 1
fi
JAVAC="$JAVA_HOME/bin/javac"
client="$root/bin/dongting-client.jar"
if [ ! -f "$client" ]; then
  echo "examples/dongting: missing $client" >&2
  exit 1
fi
mkdir -p "$root/bin/classes"
"$JAVAC" --release 17 -cp "$client" -d "$root/bin/classes" \
  "$root/worker/src/dongtingworker/"*.java
echo "built $root/bin/classes"
