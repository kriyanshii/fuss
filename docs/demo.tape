# Render from the repo root with Fuss on PATH: vhs docs/demo.tape
# Input: the original and reduced seed-2 bundles from examples/seaweedfs/README.md.
# After setting up weed 4.55 and seaweedworker, capture them in a fresh directory:
# export DEMO_DIR="$(mktemp -d)"
# fuss -target-config examples/seaweedfs/seaweedfs-3filer.yaml -seed 2 -n 1 -strict-exit -json -save-bundle "$DEMO_DIR/seed-2"
# fuss shrink "$DEMO_DIR/seed-2"
# The two long commands are captions. Read results from disk and run explain live.
Output docs/demo.gif
Output docs/demo.mp4
Require fuss
Require jq
Set Shell "bash"
Set FontSize 18
Set Width 1100
Set Height 620
Set Padding 24
Set Theme "Catppuccin Mocha"
Set TypingSpeed 24ms
Set Framerate 30

Hide
Type `export PATH="$PWD:$PATH"; cd "${DEMO_DIR:-/tmp/seaweedfs-3filer-failed}" || exit 1`
Enter
Type@1ms `PS1='$ '; clear; printf '\033[1;36mFUSS   /   SeaweedFS 4.55     |     Saved trial + reduced schedule\033[0m\n\n'; read -er -p '  > ' capture; read -er -p '    ' flags; jq -r '"  Seed \(.seed)    \(.verdict)    Check: \(.check_reason)\n"' seed-2/bundle.json; read -er -p '  > ' shrink; jq -rs 'map(map(select(.action != "heal_all"))) | "  Faults: \(.[0]|length) -> \(.[1]|length)    Kept: \(.[1][0].action) on \(.[1][0].targets[0])\n"' seed-2{,-shrunk}/nemesis_events.json`
Enter
Sleep 300ms
Show
Sleep 400ms
Type `fuss -target-config examples/seaweedfs/seaweedfs-3filer.yaml -seed 2 -n 1 \`
Enter
Type "-json -save-bundle seed-2 -strict-exit"
Enter
Sleep 2s

Type "fuss shrink seed-2"
Enter
Sleep 2200ms

Type "fuss explain seed-2-shrunk | head -11"
Enter
Sleep 6300ms
