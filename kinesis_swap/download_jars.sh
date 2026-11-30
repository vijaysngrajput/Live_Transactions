#!/usr/bin/env bash
# Gets the two connector jars the engines need into kinesis_swap/jars/. Safe to run again.
# The jars are big, so git ignores the folder (see .gitignore).
#
#   Flink: the Kinesis SQL connector, from Maven Central (12 MB).
#   Spark: the awslabs Kinesis connector for Spark 4 (87 MB). It is not on Maven Central, and
#          there is no prebuilt jar for Spark 4. If the spike built one, it is copied from
#          spike/jars/. Otherwise it is built from source, inside Docker, at the commit the
#          spike tested (about 2 minutes after the Maven image is pulled).
set -euo pipefail
HERE="$(cd "$(dirname "$0")" && pwd)"
JARS="$HERE/jars"
mkdir -p "$JARS"
M=https://repo1.maven.org/maven2

FLINK=flink-sql-connector-aws-kinesis-streams-6.0.1-2.0.jar
if [ ! -s "$JARS/$FLINK" ]; then
  echo "get $FLINK"
  curl -fsSL "$M/org/apache/flink/flink-sql-connector-aws-kinesis-streams/6.0.1-2.0/$FLINK" -o "$JARS/$FLINK"
fi

SPARK=spark-streaming-sql-kinesis-connector_2.13-2.1.0-SNAPSHOT.jar
BUILT="$HERE/../spike/jars/spark-4.3/$SPARK"
if [ ! -s "$JARS/$SPARK" ]; then
  if [ -s "$BUILT" ]; then
    echo "copy $SPARK from spike/jars/"
    cp "$BUILT" "$JARS/$SPARK"
  else
    COMMIT=3383b8d438af271cb8211e55a689930dbf18ea12
    WORK="$(mktemp -d)"
    echo "build $SPARK from awslabs/spark-sql-kinesis-connector at $COMMIT"
    curl -fsSL "https://github.com/awslabs/spark-sql-kinesis-connector/archive/$COMMIT.tar.gz" | tar xz -C "$WORK"
    docker run --rm --name marigold-mvn -v marigold_m2:/root/.m2 -v "$WORK/spark-sql-kinesis-connector-$COMMIT":/src -w /src \
      maven:3.9-eclipse-temurin-17 mvn -B -ntp package -DskipTests
    cp "$WORK/spark-sql-kinesis-connector-$COMMIT/target/$SPARK" "$JARS/$SPARK"
    docker volume rm marigold_m2 >/dev/null
  fi
fi
ls -l "$JARS"
