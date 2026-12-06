# Google Cloud Pub/Sub

Publishes each event as a message to a Google Cloud Pub/Sub topic. Use it to feed subscribers.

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
    kind: pubsub
    projectId: my-project
    topic: evaluation-events
    googleCredentials: {fromEnv: GOOGLE_CREDENTIALS_JSON}
```

## What arrives

One message for each event; the data is the JSON of the event:

```json
{"kind":"feature","userKey":"u1","creationDate":1617970547,"key":"new-checkout","variation":"enabled","value":true,"default":false,"version":"","source":"SERVER"}
```

## Options

| Key | Type | Default | Meaning |
|---|---|---|---|
| `kind` | string | required | `pubsub` |
| `projectId` | string | required | The Google Cloud project |
| `topic` | string | required | The topic; it must exist |
| `googleCredentials` | secret | application default credentials | The JSON of a service account key |

The exporter also takes the [settings every exporter takes](README.md#settings-every-exporter-takes). The messages are
always JSON.

## Credentials and permissions

Without `googleCredentials` the relay uses the application default credentials of its environment. The account needs
to publish to the topic (the role Pub/Sub Publisher).

## Limits

- A send that fails is tried again as a whole: a subscriber can receive a message twice.
- Pub/Sub does not promise the order of the messages.

Next: [Google Cloud BigQuery](google-cloud-bigquery.md).
