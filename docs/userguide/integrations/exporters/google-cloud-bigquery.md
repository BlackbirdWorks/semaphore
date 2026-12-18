# Google Cloud BigQuery

Streams the events as rows into a Google BigQuery table. Use it to query events with SQL.

## Example

```yaml
version: 2
connections:
  files: {type: file, path: ./store}
flags:
  sources:
    - {connection: files, key: flags/checkout.yaml}
exporters:
  evaluations:
    kind: bigquery
    projectId: my-project
    datasetId: semaphore
    tableName: feature_flag_evaluations
    autoMigrate: true
    googleCredentials: {fromEnv: GOOGLE_CREDENTIALS_JSON}
```

With `autoMigrate: true` the exporter creates the dataset and the table when they are missing.

## What arrives

One row for each event. The default table is `feature_flag_evaluations`; for `eventType: usage` it is `flag_usage`.
Give a `tracking` exporter its own `tableName`.

| `eventType` | Columns |
|---|---|
| `feature` | `kind`, `context_kind`, `user_key`, `creation_date`, `key`, `variation`, `value` (JSON), `default`, `version`, `source`, `metadata` (JSON) |
| `tracking` | `kind`, `context_kind`, `user_key`, `creation_date`, `key`, `tracking_details` (JSON), `evaluation_context` (JSON) |
| `usage` | `kind`, `flag_set`, `key`, `count`, `last_used`, `window_start`, `window_end` (timestamps), `creation_date` |

## Options

| Key | Type | Default | Meaning |
|---|---|---|---|
| `kind` | string | required | `bigquery` |
| `projectId` | string | required | The Google Cloud project |
| `datasetId` | string | required | The dataset |
| `tableName` | string | see above | The table |
| `autoMigrate` | boolean | `false` | Creates the dataset and the table when missing |
| `googleCredentials` | secret | application default credentials | The JSON of a service account key |

The exporter also takes the [settings every exporter takes](README.md#settings-every-exporter-takes).

## Credentials and permissions

Without `googleCredentials` the relay uses the application default credentials of its environment. The account needs
to insert rows into the table (the role BigQuery Data Editor on the dataset); with `autoMigrate` it also needs to
create tables and datasets.

## Limits

- A batch is sent in inserts of at most 10000 rows.
- A failed batch is tried again; a row can be inserted twice. Every row has an insert id (64 characters) that BigQuery
  uses for best-effort de-duplication (about a minute).
  - Within one batch, two evaluations of one flag by one user in the same second get different ids and both arrive.
  - A retry of a batch by the same relay process has the same ids, so BigQuery can drop the rows it already took. A
    retry by another process, or after a restart, has other ids.
  - Two evaluations of one flag by one user in the same second that are in two different batches share an id, and
    BigQuery may drop the second.

Next: [Azure Blob Storage](azure-blob-storage.md).
