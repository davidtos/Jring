#!/usr/bin/env bash
# Build the ring, then the self-test and the cross-process round-trip fixture.
# Two passes are needed: the @Flyweight annotations and processor first, then
# the library, then the tests with the processor on the path (which generates
# QuoteFlyweight/NamedQuoteFlyweight/PrimitivesFlyweight into generated/).
set -euo pipefail
cd "$(dirname "$0")"

JAVA_HOME=${JAVA_HOME:-$HOME/.jdks/jdk-25-temurin}
if [ ! -x "$JAVA_HOME/bin/javac" ]; then
    JAVA_HOME=/home/david/Projects/ProfilerMcp/.toolchain/jdk
fi
JAVAC="$JAVA_HOME/bin/javac"
command -v "$JAVAC" >/dev/null || { echo "no javac; set JAVA_HOME" >&2; exit 1; }

rm -rf out generated
mkdir -p out/annotations out/processor out/classes out/test-classes generated

echo "== annotations =="
"$JAVAC" --release 25 -d out/annotations \
    src/main/java/io/ipcring/flyweight/Flyweight.java \
    src/main/java/io/ipcring/flyweight/FixedString.java \
    src/main/java/io/ipcring/flyweight/FixedBytes.java

echo "== annotation processor =="
"$JAVAC" --release 25 -cp out/annotations -d out/processor \
    src/main/java/io/ipcring/flyweight/processor/FlyweightProcessor.java

echo "== library =="
SOURCES=$(find src/main/java -name '*.java' \
    ! -path '*/flyweight/processor/*' \
    ! -name 'Flyweight.java' ! -name 'FixedString.java' ! -name 'FixedBytes.java')
"$JAVAC" -source 25 -target 25 -Xlint:all -Xlint:-processing \
    --add-exports java.base/jdk.internal.vm.annotation=ALL-UNNAMED \
    --add-modules jdk.management \
    -cp out/annotations -d out/classes $SOURCES

echo "== tests (generating flyweights) =="
# shellcheck disable=SC2046
"$JAVAC" -source 25 -target 25 --add-modules jdk.management \
    --add-exports java.base/jdk.internal.vm.annotation=ALL-UNNAMED \
    -cp out/classes:out/annotations \
    -processorpath "out/processor:out/annotations" \
    -processor io.ipcring.flyweight.processor.FlyweightProcessor \
    -s generated -d out/test-classes \
    $(find src/test/java -name '*.java')

echo "build OK: $(find out/classes out/test-classes -name '*.class' | wc -l) classes, generated:"
find generated -name '*.java' -printf '  %p\n'
