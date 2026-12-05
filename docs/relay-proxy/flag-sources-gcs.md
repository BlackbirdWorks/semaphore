# Flag sets from Google Cloud Storage

The relay can read its flag set files and flag files from a Google Cloud Storage bucket, the way it reads them from S3.
Use a connection of type `googleStorage`. How the relay finds and serves the files is the same as for S3: see
[flag sets from your buckets](flag-sources.md).

- You add, change and remove flag sets by writing and deleting objects. No restart.
- The relay lists the prefix of a source. An object whose generation did not change is not downloaded again.
- Nothing is kept on disk, unless you set the optional [cache directory](flag-sources.md#cache-directory). A restart
  reads the bucket again.

## Example

```yaml
version: 2
connections:
  gcs:
    type: googleStorage
    bucket: acme-flags
    prefix: team-a                              # optional: every key lives below team-a/
    credentialsJson: {fromFile: /run/secrets/gcs-key.json}   # optional: see Credentials
    maxRequestsPerSecond: 20                    # optional
flagSets:
  pollInterval: 30s
  sources:
    - {connection: gcs, prefix: flagsets/}      # lists gs://acme-flags/team-a/flagsets/
```

A flag set file `team-a/flagsets/checkout.yaml` in the bucket is written as in [flag sets from your buckets](flag-sources.md#the-flag-set-file):

```yaml
apiKeys: [8d3b5f0e-6a4f-4c8e-9c3e-2f2f5d1a7b10]
flags:
  - key: flags/checkout.yaml                    # gs://acme-flags/team-a/flags/checkout.yaml
```

## Connection settings

| Key | Default | Meaning |
|---|---|---|
| `bucket` | required | The name of the bucket |
| `prefix` | none | A folder put before every key. The prefix of a source and the keys of a flag set file are below it |
| `credentialsJson` | none | The key file of a service account, as a secret: `{fromFile: PATH}` or `{fromEnv: NAME}` |
| `endpoint` | the Google API | The JSON API address, for an emulator, see [Emulator](#emulator) |
| `timeouts.request` | `30s` | The longest one request may take, at most `10m` |
| `maxRequestsPerSecond` | none | Optional cap on the requests of this connection, see [Request limit](flag-sources.md#request-limit) |

## Credentials

- With no `credentialsJson` the relay uses the application default credentials of its environment: the service account
  of the pod or the machine, or `GOOGLE_APPLICATION_CREDENTIALS`.
- With `credentialsJson` it uses that service account key file.
- With an `endpoint` and no `credentialsJson` the relay sends no credentials and asks no metadata server. This is for
  emulators.
- The key file is never written to a log, an error, `/info` or a trace.

The identity needs two permissions on the bucket: `storage.objects.list` and `storage.objects.get`. The role
`roles/storage.objectViewer` has both.

## Emulator

Point `endpoint` at the JSON API of the emulator, for example [fake-gcs-server](https://github.com/fsouza/fake-gcs-server):

```yaml
version: 2
connections:
  gcs:
    type: googleStorage
    bucket: acme-flags
    endpoint: http://127.0.0.1:4443/storage/v1/
flagSets:
  sources:
    - {connection: gcs, prefix: flagsets/}
```

`endpoint` must be `https`, or `http` for a loopback address. It carries no user, query or fragment.

## Client settings

The connection takes a `client` section for the options of its HTTP, AWS or database client that it has no key of its own
for: see [client settings of a connection](connection-client-settings.md).

## If it does not work

The relay logs `the pass failed` with the reason, keeps the last good flag sets and tries again at the next poll. The
message `object store access refused` means the identity lacks `storage.objects.list` or `storage.objects.get` on the
bucket, or the key file is wrong. The message `the bucket or container does not exist` means the `bucket` name or the
`endpoint` is wrong. See the [runbook](runbook.md) for a store outage.

## If you come from GO Feature Flag

The GO Feature Flag `googleStorage` retriever reads one object (`bucket`, `object`). Here the bucket is the `bucket` of
the connection and each object is a `key` entry of a flag set file. See
[the configuration conversion](../migration/goff-config-conversion.md#table-5-retrievers-the-flag-sources).
