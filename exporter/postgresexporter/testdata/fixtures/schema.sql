CREATE TABLE semaphore_usage_buckets (
  flag_set     text COLLATE "C" NOT NULL,
  res          smallint         NOT NULL,
  bucket_start timestamptz      NOT NULL,
  flag         text COLLATE "C" NOT NULL,
  n            bigint           NOT NULL,
  expires_at   timestamptz      NOT NULL,
  PRIMARY KEY (flag_set, res, bucket_start, flag)
);
CREATE INDEX ON semaphore_usage_buckets (expires_at);

CREATE TABLE semaphore_usage_last (
  flag_set   text COLLATE "C" NOT NULL,
  flag       text COLLATE "C" NOT NULL,
  last_used  bigint           NOT NULL,
  expires_at timestamptz,
  PRIMARY KEY (flag_set, flag)
);
CREATE INDEX ON semaphore_usage_last (expires_at);
CREATE INDEX ON semaphore_usage_last (flag_set, last_used, flag);
