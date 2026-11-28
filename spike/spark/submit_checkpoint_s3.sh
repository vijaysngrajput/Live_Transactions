#!/usr/bin/env bash
# Runs inside the spike-spark4 container.
J=/opt/spike-jars
exec /opt/spark/bin/spark-submit \
  --jars $J/hadoop-aws-3.5.0.jar,$J/bundle-2.35.4.jar,$J/analyticsaccelerator-s3-1.3.1.jar \
  /spike/checkpoint_s3.py "$@"
