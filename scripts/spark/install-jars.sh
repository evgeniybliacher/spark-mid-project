#!/usr/bin/env bash

set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
PROJECT_ROOT="$(cd "$SCRIPT_DIR/../.." && pwd)"

JARS_DIR="$PROJECT_ROOT/infrastructure/spark/jars"

MAVEN_URL="https://repo.maven.apache.org/maven2"

mkdir -p "$JARS_DIR"

download_jar() {
    local relative_path="$1"
    local filename

    filename="$(basename "$relative_path")"

    if [[ -s "$JARS_DIR/$filename" ]]; then
        echo "[SKIP] $filename already exists"
        return 0
    fi

    echo "[INFO] Downloading $filename"

    curl -fL --retry 3 \
        "$MAVEN_URL/$relative_path" \
        -o "$JARS_DIR/$filename.tmp"

    mv "$JARS_DIR/$filename.tmp" "$JARS_DIR/$filename"

    echo "[OK] $filename"
}

download_jar \
    "org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar"

download_jar \
    "com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar"

echo "[INFO] All Spark dependencies are installed"
