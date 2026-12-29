#!/bin/sh
# Launch the Java pipe_kv worker. Classes and the client jar live under bin/.
set -eu
root=$(CDPATH= cd -- "$(dirname "$0")/.." && pwd)
JAVA=$(/bin/sh "$root/scripts/java-home.sh")
classes="$root/bin/classes"
client="$root/bin/dongting-client.jar"
if [ ! -d "$classes" ] || [ ! -f "$client" ]; then
  echo "examples/dongting: build worker first: examples/dongting/scripts/build-worker.sh" >&2
  exit 1
fi
exec "$JAVA" -cp "$classes:$client" dongtingworker.Main "$@"
