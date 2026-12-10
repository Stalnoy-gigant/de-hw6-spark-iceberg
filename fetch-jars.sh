#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
mkdir -p .runtime/jars
base=https://repo.maven.apache.org/maven2
for artifact in \
  org/apache/iceberg/iceberg-spark-runtime-4.0_2.13/1.10.1/iceberg-spark-runtime-4.0_2.13-1.10.1.jar \
  org/xerial/sqlite-jdbc/3.49.1.0/sqlite-jdbc-3.49.1.0.jar; do
  jar=".runtime/jars/${artifact##*/}"
  curl --fail --silent --show-error --location --retry 2 "$base/$artifact" -o "$jar.tmp"
  mv "$jar.tmp" "$jar"
done
