# PostgreSQL

Reads flags from a PostgreSQL table: one row for each flag.

## Example

```yaml
version: 2
connections:
  pg:
    type: postgresql
    uri: {fromEnv: POSTGRES_URI}
flags:
  sources:
    - {connection: pg, key: flags.json}
```

`key: flags.json` reads every row of the table `flags`. A table is a flag file, so it works in `flags.sources`, or as
a flag file of a flag set file, but not in `flagSets.sources`. It cannot be listed: a `prefix` is refused.

## What the table holds

```sql
CREATE TABLE flags (
    flag_name VARCHAR(255) NOT NULL,
    flagset   VARCHAR(255) NOT NULL,
    config    JSONB NOT NULL,
    UNIQUE (flag_name, flagset)
);

INSERT INTO flags (flag_name, flagset, config) VALUES (
    'new-checkout', 'default',
    '{"variations": {"enabled": true, "disabled": false}, "defaultRule": {"variation": "enabled"}}'
);
```

`config` must be a JSON object; a row with a missing name or a bad `config` is left out. Name a table as
`schema.table.json`; `table/team-a.json` reads only the rows whose `flagset` column is `team-a`.

## Options

| Key | Type | Default | Meaning |
|---|---|---|---|
| `type` | string | required | `postgresql` |
| `uri` | secret | required | The connection string with user and password, `fromEnv` or `fromFile` |
| `columns.flagName` | string | `flag_name` | The column with the flag name |
| `columns.config` | string | `config` | The column with the definition |
| `columns.flagset` | string | `flagset` | The column with the flag set; read only for a `table/flagset.json` key |
| `tls.caBundleFile` | string | none | A PEM file; replaces the system roots and turns TLS on |
| `tls.minVersion` | string | `1.2` | `1.2` or `1.3` |
| `timeouts.request` | duration | `30s` | Time for one read, at most `10m` |
| `maxRequestsPerSecond` | integer | none | Caps the requests of the connection |

Options of the `uri` (driver parameters):

- `sslmode` (default `prefer`: TLS if the server offers it). Use `verify-full` for a database on another host, or set `tls.caBundleFile`.
- `pool_max_conns` and `pool_min_conns` set the pool size; the `client` section, when it names them, wins.
- `target_session_attrs` and `application_name` are passed to the driver.

## Credentials and permissions

The relay only reads: it needs `SELECT` on the table, and nothing more. Each pass is one statement; the first time it
reads a table, and again every ten minutes, it also reads the system catalog (`pg_attribute` and `pg_trigger`, which
every role may read) to see whether the table can be read incrementally:

```sql
CREATE ROLE semaphore LOGIN PASSWORD '<password>';
GRANT CONNECT ON DATABASE flags TO semaphore;
GRANT USAGE ON SCHEMA public TO semaphore;
GRANT SELECT ON flags TO semaphore;
```

## Read only what changed

The relay reads the table at every `flagSets.pollInterval`. It does not use `LISTEN` or `NOTIFY`. A table whose
content did not change is not loaded again.

A table that has a `timestamptz` column named `updated_at` (a fixed name, no setting) and a trigger that sets it is read
in full once, and then each poll reads only the rows changed since the last one. A table without them (every table made
for GO Feature Flag) works as before: the whole table is read at every poll, and the relay logs once (INFO)
`postgresql table: no timestamptz column updated_at; every pass reads the whole table. To read only what changed add the column, its trigger and an index (see the PostgreSQL page)`.
`/info` shows `deltaUnavailable: true` for it under `config.incremental`.

To opt in, run this as the owner of the table. It can run again:

```sql
ALTER TABLE flags ADD COLUMN IF NOT EXISTS updated_at timestamptz NOT NULL DEFAULT clock_timestamp();

CREATE OR REPLACE FUNCTION semaphore_touch_updated_at() RETURNS trigger LANGUAGE plpgsql AS $$
BEGIN
    NEW.updated_at := clock_timestamp();
    RETURN NEW;
END $$;

DROP TRIGGER IF EXISTS flags_touch ON flags;
CREATE TRIGGER flags_touch BEFORE INSERT OR UPDATE ON flags
    FOR EACH ROW EXECUTE FUNCTION semaphore_touch_updated_at();

CREATE INDEX IF NOT EXISTS flags_changed ON flags (flagset, updated_at);
```

- The trigger must be enabled for normal writes (not `ENABLE REPLICA TRIGGER`), fire for every update (no `UPDATE OF`
  column list) and have no `WHEN` condition. The relay checks this in the catalog. A trigger that is dropped, disabled
  or changed while the relay runs is found within ten minutes: one WARN, a full read at every poll, and incremental
  reads again once the check passes.
- A relay that is already running finds the new column and trigger at its next catalog check, within ten minutes, and reads
  only what changed from then on. A restart does it at once.
- `ADD COLUMN` with the volatile default rewrites the table under an `ACCESS EXCLUSIVE` lock, which a small flag table
  does not notice. For a large table add the column without a default, fill it in batches, then run
  `ALTER TABLE flags ALTER COLUMN updated_at SET DEFAULT clock_timestamp();` and
  `ALTER TABLE flags ALTER COLUMN updated_at SET NOT NULL;`.
- `CREATE INDEX` here is not `CONCURRENTLY`: use that for a table that is written to while the index is built. The index
  on `(flagset, updated_at)` serves a key with a flag set (`flags/team-a.json`); a key for the whole table
  (`flags.json`) wants an index on `(updated_at)`. Without an index the reads work, and a delta scans the table.
- Write `updated_at` with `clock_timestamp()` (as the trigger does), not `now()`.

What is read, and when:

- The first poll, and then every ten minutes, reads the whole table (the safety net for what a delta cannot see). The
  polls between read the rows with `updated_at` up to two minutes before the newest one seen.
- A delete leaves no trace in a row: every poll also counts the flags of the table, and when the count differs from the
  flags held, the whole table is read at the next poll.
- A row whose `updated_at` is `NULL`, `infinity` or `-infinity` is a row without an update time: the whole table is read
  at every poll until it has one, and the relay logs `postgresql table: rows without an update time are served; every pass reads the whole table until they have one`. The statement does not fail.
- A flag name with several rows (a key without a flag set on a table that holds several flag sets) is read in full at
  every poll, with one WARN, until each name has one row.
- A table on a hot standby is read in full at every poll (one INFO line says why): the stamps come from the primary and
  the standby lags behind it. Not verified against a real standby.
- Limits, all bounded by the ten minute full read: a writer transaction that stays open longer than two minutes after its write
  (an insert or a delete is found by the count at the next poll, an update of a flag already served up to ten minutes
  late); a restore that brings back rows with older times and the same number of rows (touch the rows or restart the
  relay to have it at once); replica lag. Write flags in short transactions.

## Size limit and bad rows

- A `config` larger than the limit of a flag file (16 MiB) is not sent over the wire: the statement answers it as too
  large. The file is refused (`/info` says `the object is over 16777216 bytes`) and the flags already served are kept. The sum of the flags also counts
  toward that limit.
- A row whose `config` is not a JSON object keeps the definition the relay holds for that flag name (a flag with none
  held is absent): the relay logs one ERROR with the number of rows, never which. A row without a flag name is left out,
  with an ERROR and the count.

## Limits

- A table that does not exist keeps the flags it served; an empty table removes its flags.

Next: [Flag file format](../../configure-flags/create-flags.md).
