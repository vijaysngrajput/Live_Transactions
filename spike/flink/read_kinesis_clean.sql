-- Spike step 4: Flink SQL reads the Kinesis stream from the emulator.
-- This version has NO metadata columns. It is the one that works.
-- Stream spike-clean has 2 open shards and no closed shards.
SET 'execution.runtime-mode' = 'streaming';
SET 'parallelism.default' = '1';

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

CREATE TABLE out_print (
  n INT, card STRING, amount INT
) WITH ('connector' = 'print');

INSERT INTO out_print SELECT * FROM tx;
