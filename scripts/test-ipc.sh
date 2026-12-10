#!/usr/bin/env bash
# Acceptance test: build, in-process self-test, then a real producer and
# consumer JVM round-tripping quotes through the shared-memory ring.
set -euo pipefail
cd "$(dirname "$0")/.."
ROOT=$(pwd)
JAVA_HOME=${JAVA_HOME:-$HOME/.jdks/jdk-25-temurin}
JAVA=("$JAVA_HOME/bin/java" --enable-native-access=ALL-UNNAMED --add-modules jdk.management)
CP="$ROOT/out/classes:$ROOT/out/test-classes"
RING=${RING:-/dev/shm/ipcring-test.ring}
LOGS="$ROOT/out/test-logs"

if [ ! -x "$JAVA_HOME/bin/java" ]; then
    echo "JAVA_HOME does not point at a JDK: $JAVA_HOME" >&2
    exit 1
fi

./build.sh
mkdir -p "$LOGS"

# Regression guard for the profile-driven codegen: generated flyweights must
# not use group-layout VarHandles (which bring checkEnclosingLayout into every
# field access).  The generator uses a cached ByteBuffer view instead.
if grep -R -n -E "groupElement|checkEnclosingLayout" generated >/dev/null; then
    echo "FAIL: generated flyweight uses group-layout VarHandle code" >&2
    grep -R -n -E "groupElement|checkEnclosingLayout" generated >&2
    exit 1
fi
echo "PASS: generated flyweights avoid group-layout VarHandles"

echo "== self-test =="
"${JAVA[@]}" -cp "$CP" io.ipcring.SelfTest

for mode in variable fixed; do
    echo "== two-process roundtrip ($mode) =="
    rm -f "$RING"*
    "${JAVA[@]}" -cp "$CP" io.ipcring.demo.RoundTrip consumer "$RING" \
        > "$LOGS/consumer-$mode.out" 2>&1 &
    CONS=$!
    sleep 0.5
    "${JAVA[@]}" -cp "$CP" io.ipcring.demo.RoundTrip producer "$RING" "$mode" \
        > "$LOGS/producer-$mode.out" 2>&1
    wait "$CONS"
    cat "$LOGS/producer-$mode.out" "$LOGS/consumer-$mode.out"
    grep -q "consumed=500000" "$LOGS/consumer-$mode.out" || {
        echo "FAIL: $mode roundtrip did not consume every record" >&2
        exit 1
    }
done
rm -f "$RING"*
echo "TEST-IPC: PASS"
