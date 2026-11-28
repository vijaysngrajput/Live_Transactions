#!/usr/bin/env bash
# Builds the awslabs Spark Kinesis connector for Spark 4 / Scala 2.13 from source, inside Docker.
# Why: there is no prebuilt jar for Spark 4 (not on Maven Central, not in the public S3 bucket).
# The spike used the main branch at commit 3383b8d438af271cb8211e55a689930dbf18ea12 (version 2.1.0-SNAPSHOT, built against Spark 4.1.0).
# Takes about 2 minutes after the Maven image is pulled.
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
COMMIT=3383b8d438af271cb8211e55a689930dbf18ea12
WORK="$(mktemp -d)"
curl -fsSL "https://github.com/awslabs/spark-sql-kinesis-connector/archive/$COMMIT.tar.gz" | tar xz -C "$WORK"
docker run --rm --name spike-mvn -v spike_m2:/root/.m2 -v "$WORK/spark-sql-kinesis-connector-$COMMIT":/src -w /src \
  maven:3.9-eclipse-temurin-17 mvn -B -ntp package -DskipTests
mkdir -p "$HERE/jars/spark-4.3"
cp "$WORK/spark-sql-kinesis-connector-$COMMIT/target/spark-streaming-sql-kinesis-connector_2.13-2.1.0-SNAPSHOT.jar" "$HERE/jars/spark-4.3/"
docker volume rm spike_m2 >/dev/null
echo "built: $HERE/jars/spark-4.3/spark-streaming-sql-kinesis-connector_2.13-2.1.0-SNAPSHOT.jar"
