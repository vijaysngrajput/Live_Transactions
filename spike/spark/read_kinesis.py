"""Spike step 5a: Spark Structured Streaming reads the Kinesis stream from the emulator.

Connector: awslabs/spark-sql-kinesis-connector (format "aws-kinesis").
Arguments: stream name, checkpoint location, seconds to run.
"""
import os
import sys

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

STREAM = sys.argv[1] if len(sys.argv) > 1 else "spike-clean"
CKPT = sys.argv[2] if len(sys.argv) > 2 else "/tmp/spike-ckpt-kinesis"
SECONDS = int(sys.argv[3]) if len(sys.argv) > 3 else 40
KINESIS_ENDPOINT = os.environ.get("KINESIS_ENDPOINT", "http://floci:4566")

spark = (SparkSession.builder.appName("spike-kinesis").master("local[2]")
         .config("spark.hadoop.fs.s3a.endpoint", "http://floci:4566")
         .config("spark.hadoop.fs.s3a.path.style.access", "true")
         .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
         .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")
         .config("spark.hadoop.fs.s3a.access.key", "test")
         .config("spark.hadoop.fs.s3a.secret.key", "test")
         .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                 "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")
print("SPARK VERSION", spark.version, "| stream", STREAM, "| checkpoint", CKPT)

raw = (spark.readStream.format("aws-kinesis")
       .option("kinesis.region", "us-east-1")
       # needed with a local endpoint: without it the connector tries to read the region
       # out of the endpoint URL and stops with "Invalid endpoint url received. Cannot parse region: http://floci:4566"
       .option("kinesis.kinesisRegion", "us-east-1")
       .option("kinesis.streamName", STREAM)
       .option("kinesis.consumerType", "GetRecords")
       .option("kinesis.endpointUrl", KINESIS_ENDPOINT)
       .option("kinesis.awsAccessKeyId", "test")
       .option("kinesis.awsSecretKey", "test")
       .option("kinesis.startingposition", "TRIM_HORIZON")
       .load())
raw.printSchema()

total = []


def each_batch(df, batch_id):
    rows = (df.select(F.col("data").cast("string").alias("json"), "partitionKey", "sequenceNumber",
                      *[c for c in df.columns if c.lower() in ("shardid", "streamname")])
            .collect())
    total.extend(rows)
    print(f"BATCH id={batch_id} rows={len(rows)}")
    for r in rows:
        print("ROW", r.asDict())


q = (raw.writeStream.foreachBatch(each_batch).option("checkpointLocation", CKPT)
     .trigger(processingTime="5 seconds").start())
q.awaitTermination(SECONDS)
q.stop()
ns = [r["json"] for r in total]
print(f"TOTAL ROWS {len(ns)} DISTINCT {len(set(ns))}")
spark.stop()
