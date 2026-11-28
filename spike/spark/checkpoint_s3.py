"""Spike step 5b: a Structured Streaming checkpoint on the emulated S3, through s3a:// with path-style access.

Uses the built-in "rate" source, so it needs no Kinesis connector.
Run 1 writes the checkpoint. Run 2 must RESTART from it (batch ids continue).
"""
import sys

from pyspark.sql import SparkSession

CKPT = sys.argv[1] if len(sys.argv) > 1 else "s3a://spike-checkpoints/rate-job"

spark = (SparkSession.builder.appName("spike-checkpoint-s3").master("local[2]")
         .config("spark.hadoop.fs.s3a.endpoint", "http://floci:4566")
         .config("spark.hadoop.fs.s3a.path.style.access", "true")
         .config("spark.hadoop.fs.s3a.connection.ssl.enabled", "false")
         .config("spark.hadoop.fs.s3a.endpoint.region", "us-east-1")
         .config("spark.hadoop.fs.s3a.access.key", "test")
         .config("spark.hadoop.fs.s3a.secret.key", "test")
         .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                 "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
         .config("spark.sql.shuffle.partitions", "2")
         .getOrCreate())
spark.sparkContext.setLogLevel("WARN")
print("SPARK VERSION", spark.version)

seen = []


def each_batch(df, batch_id):
    seen.append((batch_id, df.count()))
    print(f"BATCH id={batch_id} rows={seen[-1][1]}")


df = spark.readStream.format("rate").option("rowsPerSecond", 5).load()
# a stateful count, so the checkpoint also holds a state store (not only offsets)
agg = df.groupBy((df.value % 3).alias("k")).count()
q = (agg.writeStream.outputMode("update").foreachBatch(each_batch)
     .option("checkpointLocation", CKPT).trigger(processingTime="3 seconds").start())
q.awaitTermination(20)
q.stop()
print("BATCH IDS THIS RUN:", [b for b, _ in seen])
spark.stop()
