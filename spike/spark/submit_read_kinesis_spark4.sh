#!/usr/bin/env bash
# Runs inside the spike-spark4 container. Arguments: stream, checkpoint location, seconds.
# The connector jar is built from source (see build_spark4_connector.sh). There is no prebuilt jar for Spark 4.
J=/opt/spike-jars
exec /opt/spark/bin/spark-submit \
  --jars $J/spark-streaming-sql-kinesis-connector_2.13-2.1.0-SNAPSHOT.jar,$J/hadoop-aws-3.5.0.jar,$J/bundle-2.35.4.jar,$J/analyticsaccelerator-s3-1.3.1.jar \
  /spike/read_kinesis.py "$@"
