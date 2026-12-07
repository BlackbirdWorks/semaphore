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

## Credentials and permissions

The relay only reads: one `SELECT` of the table at each poll, and one `SELECT` of the system catalog (`pg_attribute` and
`pg_trigger`, which every role may read) the first time it reads a table:

```sql
CREATE ROLE semaphore LOGIN PASSWORD '...';
GRANT CONNECT ON DATABASE flags TO semaphore;
GRANT USAGE ON SCHEMA public TO semaphore;
GRANT SELECT ON flags TO semaphore;
```

## How changes are picked up

The relay reads the table at every `flagSets.pollInterval`. It does not use `LISTEN` or `NOTIFY`. It reads the whole
table, or only the rows changed since the last poll when the table has a `timestamptz` column `updated_at` that a
trigger sets. A table whose content did not change is not loaded again.

- A table with the column and trigger is read in full on the first poll and then every ten minutes (a safety net for
  writes a delta cannot see); the polls between read only the changed rows.
- The relay asks the system catalog again every ten minutes, not only the first time, to notice a trigger that was
  added, dropped or disabled.
- A poll whose row count disagrees with the flags held reads the changed rows and then the whole table.
- A flag name that has several rows is read in full at every poll, with one warning, until each name has one row.

## Limits

- A table that does not exist keeps the flags it served; an empty table removes its flags.

Next: [Flag file format](../../configure-flags/create-flags.md).
