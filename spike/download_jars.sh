#!/usr/bin/env bash
# Downloads the connector jars the spike needs into spike/jars/. Safe to run again.
set -euo pipefail
cd "$(dirname "$0")/jars"
M=https://repo1.maven.org/maven2
get() { # get <dir> <url>
  mkdir -p "$1"; f="$1/$(basename "$2")"
  [ -s "$f" ] || { echo "get $f"; curl -fsSL "$2" -o "$f"; }
}
# Flink: Kinesis SQL connector (the only release line for Flink 2.x)
get flink-2.3 $M/org/apache/flink/flink-sql-connector-aws-kinesis-streams/6.0.1-2.0/flink-sql-connector-aws-kinesis-streams-6.0.1-2.0.jar
# Spark 4.3.0 ships Hadoop 3.5.0. S3A needs hadoop-aws of the SAME version, plus the AWS SDK v2 bundle (686 MB).
get spark-4.3 $M/org/apache/hadoop/hadoop-aws/3.5.0/hadoop-aws-3.5.0.jar
get spark-4.3 $M/software/amazon/awssdk/bundle/2.35.4/bundle-2.35.4.jar
# hadoop-aws 3.5.0 also needs this jar. Without it: NoClassDefFoundError software/amazon/s3/analyticsaccelerator/request/ObjectClient
get spark-4.3 $M/software/amazon/s3/analyticsaccelerator/analyticsaccelerator-s3/1.3.1/analyticsaccelerator-s3-1.3.1.jar
# Spark Kinesis connector (awslabs). Not on Maven Central. The only prebuilt jar is 1.4.2 for Scala 2.12 (Spark 3.x).
get spark-3.5 https://awslabs-code-us-east-1.s3.amazonaws.com/spark-sql-kinesis-connector/spark-streaming-sql-kinesis-connector_2.12-1.4.2.jar
# Spark 3.5.x ships Hadoop 3.3.4. S3A needs hadoop-aws 3.3.4 and the AWS SDK v1 bundle it was built with (280 MB).
get spark-3.5 $M/org/apache/hadoop/hadoop-aws/3.3.4/hadoop-aws-3.3.4.jar
get spark-3.5 $M/com/amazonaws/aws-java-sdk-bundle/1.12.262/aws-java-sdk-bundle-1.12.262.jar
