# Apache Kafka

Publishes each event as a message to a Kafka topic. Use it to feed stream processing.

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
    kind: kafka
    kafka:
      topic: semaphore-events
      addresses: ["kafka-1:9092"]
```

## What arrives

One message for each event. The key is the user key of the event, so the events of one user keep their order in one
partition. The value is the JSON of the event:

```json
{"kind":"feature","userKey":"u1","creationDate":1617970547,"key":"new-checkout","variation":"enabled","value":true,"default":false,"version":"","source":"SERVER"}
```

## Options

| Key | Type | Default | Meaning |
|---|---|---|---|
| `kind` | string | required | `kafka` |
| `kafka.topic` | string | required | The topic |
| `kafka.addresses` | list of strings | required | Brokers, each `host:port` |
| `kafka.clientId`, `kafka.version`, `kafka.rackId` | string | client defaults | Identity and protocol of the client |
| `kafka.net`, `kafka.producer`, `kafka.metadata` | map | client defaults | Network (TLS, SASL), producer and metadata settings of the Kafka client |

The exporter also takes the [settings every exporter takes](README.md#settings-every-exporter-takes). The events are
always JSON: `format` has no effect. The keys of `kafka` are listed in the
[bootstrap file reference](../../relay-proxy/bootstrap-config.md); a missing or zero value keeps the default of the
client.

## Credentials and permissions

Put the login in `kafka.net.sasl` and the certificates in `kafka.net.tls`, with secret references. The login needs
the right to write to the topic.

## Limits

- The topic must exist, or the brokers must create it.
- A failed send is tried again as a whole: a consumer can see a message twice.

Next: [OpenTelemetry](opentelemetry.md).
