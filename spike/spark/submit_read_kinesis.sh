#!/usr/bin/env bash
# Runs inside the spike-spark35 container. Arguments: stream, checkpoint location, seconds.
J=/opt/spike-jars
exec /opt/spark/bin/spark-submit \
  --jars $J/spark-streaming-sql-kinesis-connector_2.12-1.4.2.jar,$J/hadoop-aws-3.3.4.jar,$J/aws-java-sdk-bundle-1.12.262.jar \
  /spike/read_kinesis.py "$@"
