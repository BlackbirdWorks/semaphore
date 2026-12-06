# PostgreSQL

Counts the use of each flag in PostgreSQL: a count for each flag and hour, a count for each flag and day, and the time
of the last use. Use it to find flags that nobody asks for.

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
[PostgreSQL flag source](../retrievers/postgresql.md#options), `client` pool settings included.

## Create the tables

The relay does not create tables: run these statements once, with a user that may create tables. Until you do, every
flush fails and logs that the tables are missing (a failed read logs `sqlstate=42P01`); the relay keeps the counts
and retries.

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

The tables are `<tableName>_buckets` and `<tableName>_last`, in the first schema of the `search_path` (`tableName` is
a name, not `schema.name`). Put your name in place of `semaphore_usage`, and quote it in every statement here
(`"1usage_buckets"`) unless it is lower case letters, digits and `_` and starts with a letter.

## What arrives

At the end of each window (`flushInterval`, default `60s`) the relay adds the counts of the window to the tables, in
one transaction, with UTC times. A row of `_buckets` is a flag set, a flag and an hour (`res` is `1`) or a day (`res`
is `2`); `n` is the count. A row of `_last` is a flag set and a flag; `last_used` is unix seconds, and `expires_at` is
the time of the flush plus `lastUsedRetention`, or `NULL` when that is `0`. Replicas add to the same rows. A last
use and an expiry never move back. PostgreSQL has no time to live: after a flush with usage records, once an hour
(counted from the last delete that worked), the relay deletes the rows whose `expires_at` is past; a failed delete is
logged, retried at the next flush with records, and never fails it. With no usage arriving, expired rows stay. Reads
from the relay leave them out; a query of your own should too: `expires_at > now()` on `_buckets`, and
`expires_at IS NULL OR expires_at > now()` on `_last` (`NULL` never expires).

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

`hourlyBuckets` and `dailyBuckets` cannot both be `false`. See the
[settings every exporter takes](README.md#settings-every-exporter-takes).

## Credentials and permissions

The relay needs `INSERT`, `UPDATE`, `DELETE` and `SELECT` on the two tables (it reads them back), never the right to
create tables. A consumer that only reads (the Go package) needs `SELECT` on them:

```sql
GRANT INSERT, UPDATE, DELETE, SELECT ON semaphore_usage_buckets, semaphore_usage_last TO semaphore;
```

## Limits

- Counts are at least once: a flush whose commit the relay did not see is sent again and counts twice.
- A flag set or key with a NUL byte, invalid UTF-8 or over 1024 bytes is left out (logged).
- A flag that nobody uses leaves `_last` `lastUsedRetention` after the last flush that wrote it.
- The usage routes and the [Go package](../../tracking/reading-usage.md#from-go) read the tables back through a second
  pool, opened at the first read (same `client` settings: up to 2 × `client.maxConns` connections). A read ends after
  `timeouts.request` (`30s`).
- Tested against PostgreSQL 19 in a container, and against a recording stand-in for the driver.

Next: [Notifiers](../notifiers/README.md).
