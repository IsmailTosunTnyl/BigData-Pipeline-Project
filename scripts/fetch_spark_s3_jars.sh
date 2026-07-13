#!/bin/bash
# Download the Hadoop S3A connector jars that let Spark talk to MinIO.
# Versions must match the Hadoop client bundled with the Spark image
# (bde2020/spark-*:3.3.0-hadoop3.3 ships Hadoop 3.3.2).
#
# The jars land in docker/jars/ (gitignored) and are passed to spark-submit
# with --jars; run this once before the first bronze ingestion.

set -euo pipefail

JARS_DIR="$(cd "$(dirname "$0")/.." && pwd)/docker/jars"
mkdir -p "$JARS_DIR"

MAVEN="https://repo1.maven.org/maven2"
HADOOP_AWS="hadoop-aws-3.3.2.jar"
AWS_SDK="aws-java-sdk-bundle-1.11.1026.jar"

fetch() {
    local url="$1" out="$2"
    if [ -s "$JARS_DIR/$out" ]; then
        echo "[=] $out already present"
    else
        echo "[+] downloading $out ..."
        curl -fSL -o "$JARS_DIR/$out" "$url"
    fi
}

fetch "$MAVEN/org/apache/hadoop/hadoop-aws/3.3.2/$HADOOP_AWS" "$HADOOP_AWS"
fetch "$MAVEN/com/amazonaws/aws-java-sdk-bundle/1.11.1026/$AWS_SDK" "$AWS_SDK"

ls -lh "$JARS_DIR"
