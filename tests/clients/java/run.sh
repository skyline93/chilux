#!/usr/bin/env bash
# Download jedis and its runtime dependencies into .jars/ if missing, then compile and run
# Smoke.java against the server at CHILUX_HOST:CHILUX_PORT (default 127.0.0.1:6379).
set -euo pipefail

cd "$(dirname "$0")"
JARS=".jars"
mkdir -p "$JARS"

JEDIS_VERSION="5.2.0"
SLF4J_VERSION="2.0.16"
MIRROR="${MAVEN_MIRROR:-https://repo1.maven.org/maven2}"

fetch() {
    # fetch <group-path> <artifact> <version>
    local path="$1" artifact="$2" version="$3"
    local file="$JARS/$artifact-$version.jar"
    if [ ! -f "$file" ]; then
        curl -fsSL "$MIRROR/$path/$artifact/$version/$artifact-$version.jar" -o "$file"
    fi
}

fetch redis/clients jedis "$JEDIS_VERSION"
fetch org/slf4j slf4j-api "$SLF4J_VERSION"
fetch org/apache/commons commons-pool2 2.12.0
fetch org/json json 20240303
fetch com/google/code/gson gson 2.11.0

CP="$JARS/*"
javac -cp "$CP" -d "$JARS" Smoke.java
java -cp "$CP:$JARS" -Dchilux.jedis.version="$JEDIS_VERSION" Smoke
