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

The relay does not create tables: run these statements once, with a user that may create tables. Until you do, every
flush fails with an error that says so, and the relay keeps the counts and tries again.

```sql
CREATE TABLE semaphore_usage_buckets (
  flag_set text COLLATE "C" NOT NULL, res smallint NOT NULL, bucket_start timestamptz NOT NULL,
  flag text COLLATE "C" NOT NULL, n bigint NOT NULL, expires_at timestamptz NOT NULL,
  PRIMARY KEY (flag_set, res, bucket_start, flag));
CREATE INDEX ON semaphore_usage_buckets (expires_at);

CREATE TABLE semaphore_usage_last (
  flag_set text COLLATE "C" NOT NULL, flag text COLLATE "C" NOT NULL, last_used bigint NOT NULL,
  expires_at timestamptz, PRIMARY KEY (flag_set, flag));
CREATE INDEX ON semaphore_usage_last (expires_at);
CREATE INDEX ON semaphore_usage_last (flag_set, last_used, flag);
```

The tables are `<tableName>_buckets` and `<tableName>_last`, in the first schema of the `search_path` (a `tableName`
is a name, not `schema.name`); the names above are for the default. The relay quotes the names: put yours in place of
`semaphore_usage`, and quote it in `CREATE TABLE` unless it is lower case letters, digits and `_`.

## What arrives

At the end of each window (`flushInterval`, default `60s`) the relay adds the counts of the window to the tables, in
one transaction, with UTC times. A row of `_buckets` is a flag set, a flag and an hour (`res` is `1`) or a day (`res`
is `2`); `n` is the count. A row of `_last` is a flag set and a flag; `last_used` is unix seconds, and `expires_at` is
the time of the flush plus `lastUsedRetention`, or `NULL` when that is `0`. Several relay replicas add to the same rows, so the counts are the sum over all replicas. A
last use and an expiry never move back.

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

The relay needs `INSERT`, `UPDATE`, `DELETE` and `SELECT` on the two tables, and nothing else (it reads them back);
it never needs the right to create tables:

```sql
GRANT INSERT, UPDATE, DELETE, SELECT ON semaphore_usage_buckets, semaphore_usage_last TO semaphore;
```

A consumer that only reads (the Go package) needs `SELECT` on the same two tables.

## Limits

- Counts are at least once: a flush whose commit the relay did not see is sent again and counts twice.
- A flag set or key with a NUL byte or invalid UTF-8 is left out (the count is logged once); the rest is stored.
- A flag that nobody uses leaves `_last` `lastUsedRetention` after the last flush that wrote it.
- PostgreSQL has no time to live: after a flush, at most once an hour, the relay deletes rows whose `expires_at` is
  past (a failed delete is logged and never fails the flush). Reads leave out expired rows, deleted or not.
- The usage routes of the relay and the [Go package](../../tracking/reading-usage.md#from-go) read the tables back;
  the relay opens a second pool for reads, at the first read, with the same `client` settings, so one relay can hold up to
  twice `client.maxConns` connections.
- `sqlstate=42P01` in the log means the tables are missing: run the DDL above.
- Tested against PostgreSQL 19 in a container, and against a recording stand-in for the driver.

Next: [Notifiers](../notifiers/README.md).
