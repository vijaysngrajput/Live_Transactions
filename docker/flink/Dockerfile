# Apache Flink 2.3.0, with Python, for milestone 6.
#
# The official image has no Python. PyFlink runs the job's Python code next to the Java runtime, so
# the image gets Python 3.12 (Ubuntu 24.04's own), a virtual environment with PyFlink, and three
# jars: the Kafka connector, Flink's Python runtime, and the S3 file system for checkpoints.
#
# PyFlink is installed here, not in the project's environment: it pins older pandas and Beam
# versions than the rest of the project uses.

FROM flink:2.3.0-scala_2.12-java17

# The official image builds and runs as the user flink. Installing needs root; it goes back at the end.
USER root

RUN apt-get update -y \
 && apt-get install -y --no-install-recommends python3 python3-venv python3-dev gcc \
 && rm -rf /var/lib/apt/lists/*

RUN python3 -m venv /opt/venv \
 && /opt/venv/bin/pip install --no-cache-dir "apache-flink==2.3.0" "psycopg[binary]==3.3.*" "fastavro>=1.9"

# The Kafka connector for Flink 2.3, Flink's Python runtime, and S3 for checkpoints and savepoints.
ADD --chown=flink:flink https://repo1.maven.org/maven2/org/apache/flink/flink-sql-connector-kafka/5.1.0-2.3/flink-sql-connector-kafka-5.1.0-2.3.jar /opt/flink/lib/
RUN cp /opt/flink/opt/flink-python-2.3.0.jar /opt/flink/lib/ \
 && mkdir -p /opt/flink/plugins/s3-fs-hadoop \
 && cp /opt/flink/opt/flink-s3-fs-hadoop-2.3.0.jar /opt/flink/plugins/s3-fs-hadoop/ \
 && chown -R flink:flink /opt/flink/lib /opt/flink/plugins

ENV PATH="/opt/venv/bin:${PATH}"
USER flink
