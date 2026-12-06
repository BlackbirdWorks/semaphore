# PostgreSQL

Counts the use of each flag in PostgreSQL: a count for each flag and hour, a count for each flag and day, and the time
of the last use. Use it to find flags that nobody asks for any more.

## Example

```yaml
version: 2
connections:
  files: {type: file, path: ./store}
  usage-db:
    type: postgresql
    uri: {fromEnv: USAGE_POSTGRES_URI}
flags:
  sources:
    - {connection: files, key: flags/checkout.yaml}
exporters:
  usage:
    kind: postgresql
    connection: usage-db
    eventType: usage
```

`eventType: usage` is required. The connection takes the options of the
[PostgreSQL flag source](../retrievers/postgresql.md#options), the pool settings of the `client` section included.

## Create the tables

The relay does not create tables: run these statements once, with a user that may create tables. If the tables are
missing, every flush fails with an error that says so, and the relay keeps the counts and tries again.

```sql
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
```

The names above are for the default `tableName`, `semaphore_usage`: the tables are `<tableName>_buckets` and
`<tableName>_last`. With another `tableName`, change the names in the statements. The tables are in the first schema of
the `search_path` of the user that the connection names; a `tableName` is a name, not `schema.name`.

## What arrives

At the end of each window (`flushInterval`, default `60s`) the relay adds the counts of the window to the tables, in
one transaction, with UTC times:

| Table | One row for | Columns that matter |
|---|---|---|
| `semaphore_usage_buckets` | a flag set, a flag and an hour or a day | `res` is `1` for an hour and `2` for a day; `bucket_start` is the first instant of the bucket; `n` is the count; `expires_at` is the end of the bucket plus the retention |
| `semaphore_usage_last` | a flag set and a flag | `last_used` is the time of the last use in unix seconds; `expires_at` is the time of the flush plus `lastUsedRetention`, or `NULL` when that is `0` |

Several relay replicas add to the same rows, so the counts are the sum over all replicas. A count only grows, the last
use never moves back, and an expiry never moves back.

## Expiry

PostgreSQL has no time to live. After a flush, and at most once an hour, the relay deletes the rows whose `expires_at`
is in the past. Rows that expired are not removed at once, and a delete that fails is logged and tried again at the
next flush; it never fails the flush. The index on `expires_at` keeps the delete cheap on a large table.

## Reading it back

Reading usage from PostgreSQL is not available yet: the usage routes and the Go package read `valkey` and `redis`
exporters only. The tables are plain SQL, so you can read them with a query meanwhile.

## Options

| Key | Type | Default | Meaning |
|---|---|---|---|
| `kind` | string | required | `postgresql` |
| `connection` | string | required | A `postgresql` connection |
| `eventType` | string | required | `usage` |
| `tableName` | string | `semaphore_usage` | The start of the two table names; at most 55 bytes, so that `_buckets` fits in 63 |
| `hourlyBuckets` | boolean | `true` | `false` turns the hourly counts off |
| `dailyBuckets` | boolean | `true` | `false` turns the daily counts off |
| `hourlyRetention` | duration | `168h` (7 days) | How long after its end an hourly count stays |
| `dailyRetention` | duration | `720h` (30 days) | How long after its end a daily count stays |
| `lastUsedRetention` | duration | `8760h` (365 days) | How long after a flush a last use stays; `0` never removes it |

`hourlyBuckets` and `dailyBuckets` cannot both be `false`. The exporter also takes the
[settings every exporter takes](README.md#settings-every-exporter-takes).

## Credentials and permissions

The relay needs `INSERT`, `UPDATE`, `DELETE` and `SELECT` on the two tables, and nothing else (`SELECT` is for the
conflict check of the upsert); it never needs the right to create tables:

```sql
GRANT INSERT, UPDATE, DELETE, SELECT ON semaphore_usage_buckets, semaphore_usage_last TO semaphore;
```

## Limits

- The relay does not create the tables, indexes or any other object.
- Counts are at least once: a flush whose commit the relay did not see is sent again and counts twice.
- The last-use expiry is for each row, not for each flag set: a flag that nobody uses disappears from the last-use table
  `lastUsedRetention` after the last flush that touched it.
- The exporter is verified against PostgreSQL 19 in a container, and against a recording stand-in for the driver in unit
  tests.

Next: [Notifiers](../notifiers/README.md).
