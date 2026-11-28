#!/usr/bin/env bash
# Runs inside the spike-flink container: turn on the S3 plugin that ships with Flink, point it at the emulator, start a local cluster.
set -e
mkdir -p /opt/flink/plugins/s3-fs-hadoop
cp /opt/flink/opt/flink-s3-fs-hadoop-*.jar /opt/flink/plugins/s3-fs-hadoop/
cat >> /opt/flink/conf/config.yaml <<'CONF'
s3.endpoint: http://floci:4566
s3.path.style.access: true
s3.access-key: test
s3.secret-key: test
CONF
/opt/flink/bin/start-cluster.sh
exec sleep infinity
