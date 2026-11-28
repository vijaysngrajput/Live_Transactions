-- Spike step 4: Flink SQL reads the Kinesis stream from the emulator.
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '1';

CREATE TABLE tx (
  n INT,
  card STRING,
  amount INT,
  shard_id STRING METADATA FROM 'shard-id' VIRTUAL,
  seq STRING METADATA FROM 'sequence-number' VIRTUAL,
  arrival TIMESTAMP_LTZ(3) METADATA FROM 'timestamp' VIRTUAL
) WITH (
  'connector' = 'kinesis',
  'stream.arn' = 'arn:aws:kinesis:us-east-1:000000000000:stream/spike-transactions',
  'aws.region' = 'us-east-1',
  'aws.endpoint' = 'http://floci:4566',
  'aws.credentials.provider' = 'BASIC',
  'aws.credentials.basic.accesskeyid' = 'test',
  'aws.credentials.basic.secretkey' = 'test',
  'source.init.position' = 'TRIM_HORIZON',
  'format' = 'json'
);

CREATE TABLE out_print (
  n INT, card STRING, amount INT, shard_id STRING, seq STRING, arrival TIMESTAMP_LTZ(3)
) WITH ('connector' = 'print');

INSERT INTO out_print SELECT * FROM tx;
