# Flags from PostgreSQL

The relay can read its flags from a PostgreSQL table. Use a connection of type `postgresql`. Each table is one flag
file: one row for each flag, as GO Feature Flag stores them. The relay serves the flags the same way as for S3: see
[flag sets from your buckets](flag-sources.md).

- You change a flag by changing its row (`INSERT`, `UPDATE`, `DELETE`). No restart.
- The relay reads the table at every poll, with one `SELECT`. It does not watch it: a change reaches the relay at the
  next poll, see `flagSets.pollInterval`. `LISTEN` and `NOTIFY` are not used.
- A table that did not change is never loaded twice.
- A table cannot be listed here: you name each one with a `key`, `<table>.json`, never a `prefix`.
- A table is a **flag file**, not a flag set file. Name it in the `flags` section of the bootstrap file, or as a flag
  file of a flag set file (`connection:` and `key:`). `flagSets.sources` does not take a `postgresql` connection.
- Nothing is kept on disk, unless you set the optional [cache directory](flag-sources.md#cache-directory). A restart
  reads the table again.

## Example

The table, in the shape of GO Feature Flag (the `id` and the indexes are yours to choose):

```sql
CREATE TABLE go_feature_flag (
    id        SERIAL PRIMARY KEY,
    flag_name VARCHAR(255) NOT NULL,
    flagset   VARCHAR(255) NOT NULL,
    config    JSONB NOT NULL,
    UNIQUE (flag_name, flagset)
);

INSERT INTO go_feature_flag (flag_name, flagset, config) VALUES (
    'new-checkout', 'default',
    '{"variations": {"enabled": true, "disabled": false}, "defaultRule": {"variation": "enabled"}}'
);
```

The relay, with the URI in the environment variable `POSTGRES_URI`:

```yaml
version: 2
connections:
  pg:
    type: postgresql
    uri: {fromEnv: POSTGRES_URI}       # postgres://user:<password>@host:5432/flags?sslmode=verify-full
    maxRequestsPerSecond: 5            # optional
flags:
  sources:
    - {connection: pg, key: go_feature_flag.json}      # the table go_feature_flag
```

Ask for the flag:

```shell
curl -s http://127.0.0.1:1031/ofrep/v1/evaluate/flags/new-checkout -X POST \
  -H 'content-type: application/json' -d '{"context":{"targetingKey":"u"}}'
```

A flag set file can use the table as one of its flag files, with its own API keys:

```yaml
apiKeys: [<your-api-key>]
flags:
  - connection: pg
    key: go_feature_flag.json
```

## Naming a table

One connection serves many tables. The `key` names one of them:

| Key | Reads |
|---|---|
| `flags.json` | every row of the table `flags` (on the search path of the user) |
| `app.flags.json` | every row of the table `flags` in the schema `app` |
| `flags/team-a.json` | the rows of `flags` whose `flagset` column is `team-a` |
| `app.flags/team-a.json` | the same, in the schema `app` |

- A table or schema name is any name PostgreSQL takes in quotes (`my-flags`, `Flags`, `team flags`), as in GO Feature
  Flag. The relay quotes every name, so `Flags.json` reads the table `"Flags"`, not `flags`: create the table with a
  quoted name if you want capitals. A quote in a name is doubled, and text such as `x; DROP TABLE y --` is only a
  strange name: it finds no table.
- A name has at most 63 bytes (PostgreSQL cuts a longer one without a word), no NUL byte, and is valid UTF-8. A key
  that breaks this is refused at the start.
- A table or schema whose name has a dot or a slash cannot be written in a key: the dot separates the schema, and the
  slash the flag set. Rename the table.
- The flag set after the slash is a value, not a name: it can hold spaces and any text.
- The flag set column is read only for a key with a flag set. A table without that column works with `flags.json`.
- `<table>.json` reads every row, whatever its `flagset`. GO Feature Flag does the same for its default flag set.
  `<table>/default.json` reads only the rows with the value `default`.
- Two flag sets in one table with the same flag name in both: `flags.json` sees the name twice, see the next section.
  Use `flags/team-a.json` and `flags/team-b.json` as separate flag files.

## The rows

- One row is one flag. The column `flag_name` is its name. The column `config` is its definition, as in
  [create flags](../configure-flags/create-flags.md). It must be a JSON object. A `JSONB` and a `TEXT` column were tested.
- A row with no name, or with a `config` that is NULL, not valid JSON or not an object, is left out. The relay logs it
  once when it appears and again when the number of rows changes (also when none is left out any more), not at every poll (see
  [If it does not work](#if-it-does-not-work)); the other flags are served.
- Two rows with the same flag name: the definition that sorts last (compared as text, after the relay writes it in
  its canonical form) is used, and the relay logs it. The order the database returns the rows in does not matter.
- The relay builds one JSON document from the table, with the flags in the order of their names and the members of
  each flag in the order of their names. The same rows give the same bytes, whatever their order in the table, so
  a table that is read again with the same content is not loaded again.
- Numbers are written the way JavaScript writes them (`1.0` is `1`, `1e2` is `100`). That is also how GO Feature
  Flag reads them.
- A table that exists and has no row is an empty flag file: its flags are removed. A table that does not exist is not
  found: see [If it does not work](#if-it-does-not-work).
- The whole file is limited in size like any flag file, see [limits](flag-sources.md#limits). The limit also bounds the
  read: a `config` over it is not sent by the server (the relay asks for its size first), and when the rows add up to
  more than the limit the relay cancels the query and drops its connection, so a very large table or value is never
  transferred or held whole. The next poll asks again.

## Permissions

The relay only reads. Make a role that can `SELECT` the tables it names:

```sql
CREATE ROLE semaphore LOGIN PASSWORD '...';
GRANT CONNECT ON DATABASE flags TO semaphore;
GRANT USAGE ON SCHEMA public TO semaphore;      -- already so for public, unless you changed it
GRANT SELECT ON go_feature_flag TO semaphore;
```

- The relay sends one `SELECT` for each table and poll. It never writes, and never reads the catalog.
- It needs `SELECT` on the columns it reads (name, config, and `flagset` for a key with a flag set), or on the table.
- Verified against PostgreSQL 16: a role that only has `SELECT` on one table, the same role asking for a table it has
  no grant on, a grant that is revoked while the relay runs (the next poll is refused and the flags stay), and a
  wrong password.

## Connection settings

| Key | Default | Meaning |
|---|---|---|
| `uri` | required | The connection string, as a secret: `{fromEnv: NAME}` or `{fromFile: PATH}`. It holds the user and the password, and is never written inline |
| `columns.flagName` | `flag_name` | The column with the name of the flag |
| `columns.config` | `config` | The column with the definition of the flag |
| `columns.flagset` | `flagset` | The column with the flag set of the row |
| `tls.caBundleFile` | none | A PEM file with the certificate authority of the server. It replaces the system roots, turns TLS on, and checks the name of the server |
| `tls.minVersion` | `1.2` | `1.2` or `1.3`. It applies when the connection uses TLS (`sslmode` in the URI, or a CA bundle) |
| `timeouts.request` | `30s` | The longest one read may take, at most `10m` |
| `maxRequestsPerSecond` | none | Optional cap on the requests of this connection, see [Request limit](flag-sources.md#request-limit) |

- The URI is a `postgres://` URL or a string of `key=value` pairs. Its options (`sslmode`, `connect_timeout`,
  `application_name`, `target_session_attrs`, ...) are the ones of the PostgreSQL driver. The driver also takes what the
  URI leaves out from the usual `PG...` environment variables of the relay.
- `pool_max_conns` and `pool_min_conns` in the URI are honoured: the defaults are 4 and 0, and the maximum is 64. The
  `maxConns` and `minConns` of the client section win over the URI.
- The default `sslmode` is `prefer`: TLS if the server offers it, and a connection without TLS if not. For a database
  that is not on the same host, set `sslmode=verify-full` in the URI, or give a `tls.caBundleFile`: with a bundle the
  relay uses TLS only, checks the certificate against the bundle and the name of the server, and does not fall back.
- The names of the columns follow the same rule as a table name (any quoted name, at most 63 bytes, no NUL). A dot or a
  slash is fine in a column name.
- The relay sets these itself:
  - at most four connections, opened when a read needs them and closed when the relay stops;
  - `application_name` is `semaphore`, unless the URI sets it;
  - the statement is sent without a prepared statement, which a connection pooler in transaction mode cannot carry
    over (a pooler was not tested);
  - no retry: the relay tries again at the next poll.
- A read never goes over `timeouts.request`. A server that cannot be reached is a failed poll after that time.

## What the relay does with an answer

| Answer | What happens |
|---|---|
| The rows | The flag file is built. An unchanged one is not loaded again |
| No row, table exists | An empty flag file: the flags of this table are removed |
| The table or the schema does not exist (`42P01`) | A flag file that was served keeps its flags; one that was never there is not served yet |
| `permission denied` (`42501`), a wrong password or user (class `28`) | Refused. A flag file that was served keeps its flags |
| A column that is not in the table (`42703`) | A failed read: check `columns` |
| A timeout, a lost connection, any other error | The flags keep what they served and the relay tries again at the next poll |

- PostgreSQL keeps no modification time for a table, and a time taken from one server would differ between relays.
  The relay records none for this flag file. Changes are detected by content, so every edit is served.
- The read is one `SELECT`. A statement sees one snapshot of the table (the default isolation level of PostgreSQL), so
  one poll never mixes two states of the table. A change of several rows is not a transaction on the relay side: commit
  them together if a flag needs it, and the relay sees all of them or none.

## What is not supported

- `LISTEN` and `NOTIFY`, or any push. The relay polls, as GO Feature Flag does. A push could be a later feature.
- A `prefix`: tables are not listed.
- A filter or a query of your own: the whole table (or one flag set of it) is the flag file.
- `flagSets.sources`: a table is a flag file, never a flag set file.
- Client certificates, `.pgpass` and the other ways of logging in that need a file are the ones the driver supports from
  the URI; they were not tested.

## Differences from GO Feature Flag

- `key: <table>.json` replaces `table`. The relay has no flag set name of its own, so `<table>.json` reads every row and
  `<table>/<flagset>.json` the rows of one flag set; `default` is a plain value there.
- A `config` that is not a JSON object is left out. GO Feature Flag also leaves out a row that is not valid JSON; for the
  JSON value `null` it keeps the flag with a `null` definition.
- Rows are sorted by the relay, not by `ORDER BY`. For a flag name that is in two rows GO Feature Flag keeps the row it
  reads last; the relay keeps the greater definition, so the result does not depend on the database.
- A table or schema name with a dot or a slash cannot be written in a key. A name of more than 63 bytes is refused.
- The relay asks the server not to send a `config` over the size limit, and it ends the read as soon as the file is over
  the limit; GO Feature Flag reads the whole table.

## Security

- The URI holds the password. It is never written to a log, an error, `/info`, `/readyz`, `/metrics` or a trace. The
  errors of the driver name the host and the user, so the relay shows its own text instead.
- Names come from the bootstrap file and the keys only. Each one is quoted as an identifier (a quote in it is doubled),
  and no text of it can end the name. The values, the size limit and the flag set, are bind parameters.
- A trace of a read has a span for each connection and each statement (`SELECT`). The span names the server address,
  the port and the database. It holds no statement, no parameter, no row, no user and no URI. On a failure it holds the
  SQLSTATE and nothing else.

## Client settings

The connection takes a `client` section for the options of its HTTP, AWS or database client that it has no key of its own
for: see [client settings of a connection](connection-client-settings.md).

## If it does not work

Read the log of the relay, in this order:

1. The relay stops at the start with `connections.pg: uri: secret cannot be resolved: environment variable
   POSTGRES_URI is not set`: the secret is missing. With `postgresql store: objectstore: invalid config: the URI cannot
   be parsed` the driver refused the URI (a user or password with `@`, `:` or `/` must be percent encoded).
2. `flags pg/go_feature_flag.json: the store refuses the object (denied)`: PostgreSQL refused the login or the
   `SELECT`.
   - `keptPrevious` is `true` when the flags of the table were served before and are kept.
   - Check the user, the password, `pg_hba.conf`, and the grant (see [Permissions](#permissions)).
3. `flags pg/go_feature_flag.json: the object does not exist`: the table (or the schema) is not in the database. Check
   the database in the URI, the search path of the user, and the name before `.json`. With `"keptPrevious":true` it was
   dropped, and the flags stay.
4. `flags pg/go_feature_flag.json: the store could not be read now (error)`, and `flag source: part of the pass failed,
   what could not be read stays as it was`: the relay got no usable answer. The log does not say why (the text of the
   driver names the host and the user). Check the host and the port, `sslmode` and `tls`, that `pg_hba.conf` accepts the
   relay. It shows after `timeouts.request` (30s) when the server does not answer.
   - With `postgresql table: a configured column is not in the table` (with `table`, `flagName`, `config` and
     `flagset`): a column of `columns` (or a default such as `flag_name`) is not in the table. The log names the
     columns of the setting, not the one that is missing: compare them with `\d <table>` in `psql`.
5. `postgresql table: rows without a flag name or without a JSON object as config are left out` with `table` and `rows`:
   some rows have no name, or a `config` that is not a JSON object. Find them:

   ```sql
   SELECT flag_name, config FROM go_feature_flag
   WHERE flag_name IS NULL OR config IS NULL OR jsonb_typeof(config) <> 'object';
   ```

6. `postgresql table: a flag name is used by several rows, the definition that sorts last is used` with `replaced`:
   find the names that are used twice:

   ```sql
   SELECT flag_name, count(*) FROM go_feature_flag GROUP BY flag_name HAVING count(*) > 1;
   ```

   The same name in two flag sets is a normal table for GO Feature Flag. Read one flag set for each flag file
   (`go_feature_flag/team-a.json`) to avoid it.
7. Nothing is logged and the flags never appear: check `key` (`<table>.json`) in the `flags` section, and `psql` with the
   same URI: `SELECT count(*) FROM go_feature_flag`.

A refused or failed read keeps the last good flags and the relay tries again at the next poll. See the
[runbook](runbook.md) for a store outage.

## What was verified

- Against a real PostgreSQL 16 in a container (the tests with the `docker` tag): a table in the shape of GO Feature Flag,
  and the same flags as the GO Feature Flag retriever of this repository reads; a changed, a new and a deleted row; an
  unchanged table that is not loaded again; rows that are not flags; a table of 5000 rows, a value of 20 MB and a table of 300000 rows read at a small size
  limit; a table that is missing, a schema that is missing, an empty table, and a table that is dropped and made
  again; a flag set, a schema and custom column names; a role with only `SELECT` on one table; a grant that is revoked
  and given back; a wrong password and an unknown user; names with a dash, a quote, capitals, a keyword, a space, unicode and statements with a comment in them (tables, a
  schema and columns); and the spans of a read.
- Against a fake server that speaks the PostgreSQL wire protocol (the tests without a tag): the lost connection, a
  server that fails, the request timeout and the timer of the driver, TLS with a CA bundle and the lowest TLS version,
  the number of connections, the statements and parameters that reach the server, the rows and bytes the server
  sent after the limit, and the relay with the stream and
  the flag sets.
- Not verified: TLS against a real server, `pg_hba.conf` rules, a connection pooler, a replica, other versions of
  PostgreSQL, and logging in with a client certificate.

## If you come from GO Feature Flag

The GO Feature Flag `postgresql` retriever reads one table. Here the database is the connection and each table is a
`key`:

| `GO Feature Flag` | Semaphore |
|---|---|
| `uri` | `connections.<name>.uri`, a secret |
| `table` | the `key` of a `flags` entry: `<table>.json` |
| `columns.flag_name`, `columns.config`, `columns.flagset` | `connections.<name>.columns.flagName`, `columns.config`, `columns.flagset` |
| the flag set of the relay | the `key` of a `flags` entry: `<table>/<flagset>.json` |

The table stays as it is. See [the configuration conversion](../migration/goff-config-conversion.md#table-5-retrievers-the-flag-sources)
and the [PostgreSQL retriever](../integrations/retrievers/postgresql.md) of the Go module and the `evaluate` command.
