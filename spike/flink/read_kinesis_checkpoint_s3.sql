-- Flink SQL reads Kinesis from the emulator, with checkpoints on the emulated S3.
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '1';
SET 'execution.checkpointing.interval' = '5s';
SET 'execution.checkpointing.dir' = 's3://spike-checkpoints/flink-job';

CREATE TABLE tx (
  n INT,
  card STRING,
  amount INT
) WITH (
  'connector' = 'kinesis',
  'stream.arn' = 'arn:aws:kinesis:us-east-1:000000000000:stream/spike-clean',
  'aws.region' = 'us-east-1',
  'aws.endpoint' = 'http://floci:4566',
  'aws.credentials.provider' = 'BASIC',
  'aws.credentials.basic.accesskeyid' = 'test',
  'aws.credentials.basic.secretkey' = 'test',
  'source.init.position' = 'TRIM_HORIZON',
  'format' = 'json'
);

CREATE TABLE out_print (n INT, card STRING, amount INT) WITH ('connector' = 'print');

INSERT INTO out_print SELECT * FROM tx;
