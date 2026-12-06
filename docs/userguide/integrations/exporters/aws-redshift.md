# AWS Redshift

Inserts the events as rows into a table of Amazon Redshift (a provisioned cluster or Serverless), through the Redshift
Data API. Use it to query events with SQL.

## Example

```yaml
version: 2
connections:
  files: {type: file, path: ./store}
  warehouse:
    type: redshift
    region: eu-west-1
flags:
  sources:
    - {connection: files, key: flags/checkout.yaml}
exporters:
  evaluations:
    kind: redshift
    connection: warehouse
    database: analytics
    workgroupName: analytics-serverless
    tableName: feature_flag_evaluations
    autoMigrate: true
```

With `autoMigrate: true` the exporter creates the table when it is missing. Without it, create the table first.

## What arrives

One row for each event. A feature table has the columns `kind`, `context_kind`, `user_key`, `creation_date`, `key`,
`variation`, `value`, `default`, `version`, `source` and `metadata`. The default table is
`feature_flag_evaluations`, `tracking_events` for `eventType: tracking`, and `flag_usage` for `eventType: usage`
(columns `kind`, `flag_set`, `key`, `count`, `last_used`, `window_start`, `window_end`, `creation_date`).

## Options

| Key | Type | Default | Meaning |
|---|---|---|---|
| `kind` | string | required | `redshift` |
| `connection` | string | required | A `redshift` connection |
| `database` | string | required | The database |
| `clusterIdentifier` | string | none | A provisioned cluster; give this or `workgroupName`, not both |
| `workgroupName` | string | none | A Serverless workgroup, by name or ARN |
| `tableName` | string | see above | The table; a schema prefix is allowed |
| `autoMigrate` | boolean | `false` | Creates the table when missing |
| `secretArn` | string | none | A Secrets Manager secret with the database login |
| `dbUser` | string | none | The database user, with `clusterIdentifier` |

The exporter also takes the [settings every exporter takes](README.md#settings-every-exporter-takes). The `redshift`
connection takes `region`, `credentials`, `timeouts` and `retry` like the
[S3 connection](../retrievers/aws-s3.md#options).

## Credentials and permissions

The identity of the relay needs these actions of the Data API: `redshift-data:BatchExecuteStatement`,
`redshift-data:DescribeStatement` and `redshift-data:CancelStatement`. For the login it also needs one of:

- `redshift-serverless:GetCredentials` (Serverless) or `redshift:GetClusterCredentialsWithIAM` (cluster): the user comes
  from the IAM identity.
- `redshift:GetClusterCredentials`, with `dbUser`, on a provisioned cluster.
- `secretsmanager:GetSecretValue` on the secret, with `secretArn`.

The database user needs `INSERT` on the table, and `CREATE` on the schema for `autoMigrate`.

## Limits

- Without `DescribeStatement` the rows can be inserted, but the exporter cannot see it and sends them again.
- A failed batch is tried again; a row can be inserted twice.

Next: [Google Cloud Storage](google-cloud-storage.md).
