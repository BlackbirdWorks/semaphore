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

With SASL and TLS, the secrets are references:

```yaml
    kafka:
      topic: semaphore-events
      addresses: ["kafka-1:9093"]
      net:
        tls: {enable: true, caFile: /etc/ssl/kafka-ca.pem}
        sasl:
          enable: true
          mechanism: SCRAM-SHA-512
          user: semaphore
          password: {fromEnv: KAFKA_PASSWORD}
```

## What arrives

One message for each event. The key is the user key of the event, so the events of one user keep their order in one
partition. The value is the JSON of the event:

```json
{"kind":"feature","userKey":"u1","creationDate":1617970547,"key":"new-checkout","variation":"enabled","value":true,"default":false,"version":"","source":"SERVER"}
```

With `eventType: usage` the exporter sends one record for each flag used in a window, in the same way. The record has the fields `kind`, `flagSet`, `key`, `count`, `lastUsed`, `windowStart`, `windowEnd` and `creationDate` (the end of the window in unix seconds):

```json
{"kind":"usage","flagSet":"default","key":"new-checkout","count":42,"lastUsed":"2026-12-09T10:00:42.017Z","windowStart":"2026-12-09T10:00:00.000Z","windowEnd":"2026-12-09T10:01:00.000Z","creationDate":1796810460}
```

A usage record has no user. Its message key is the name of the flag set.

## Options

| Key | Type | Default | Meaning |
|---|---|---|---|
| `kind` | string | required | `kafka` |
| `kafka.topic` | string | required | The topic |
| `kafka.addresses` | list of strings | required | Brokers, each `host:port` |
| `kafka.clientId`, `kafka.version`, `kafka.rackId` | string | client defaults | Identity and protocol of the client |
| `kafka.apiVersionsRequest` | boolean | client default | Asks the brokers for the API versions they speak |
| `kafka.channelBufferSize` | integer | client default | Size of the internal channels |
| `kafka.net.tls` | map | off | `enable`, `insecureSkipVerify`, `serverName`, `caFile`, `certFile`, `keyFile` |
| `kafka.net.sasl` | map | off | `enable`, `mechanism` (`PLAIN`, `SCRAM-SHA-256`, `SCRAM-SHA-512`, `GSSAPI`), `user`, `password` (secret) |
| `kafka.net.dialTimeout`, `readTimeout`, `writeTimeout`, `keepAlive` | duration | derived (see below) | Connection timeouts |
| `kafka.net.maxOpenRequests` | integer | client default | Requests in flight for one connection |
| `kafka.producer` | map | client defaults | `requiredAcks` (`none`, `local`, `all`), `compression`, `partitioner`, `idempotent`, `maxMessageBytes`, `timeout`, `retry`, `flush` |
| `kafka.metadata` | map | client defaults | `refreshFrequency`, `timeout`, `retry`, `full`, `allowAutoTopicCreation` |

The exporter also takes the [settings every exporter takes](README.md#settings-every-exporter-takes). The events are
always JSON: `format` has no effect. A missing or zero value keeps the default of the client.

## Delivery and timeouts

Delivery is at least once. A flush ends at its deadline (the longest of `flushInterval`, `30s` and `retry.maxElapsed`) even if the broker has not answered; the send that was running may still reach the broker, and the next flush sends the same events again, so a consumer can see a message twice.

To let a send end with an error before that deadline, the relay sets the timeouts you leave out: `kafka.net.dialTimeout`, `writeTimeout`, `readTimeout`, `kafka.producer.timeout` and `kafka.producer.retry.max` (one retry). They are derived from three quarters of the deadline, and never longer than the client defaults. With the default `flushInterval` of `60s` that is 5.6 s to dial, write and for the broker to answer, 11.2 s to read, and 45 s at most for the produce request of one send. A value you set is never changed.

The 45 s do not include the refresh of the cluster metadata that the client makes after a failed attempt. The client asks every broker in turn, each one that is down costs a full dial timeout, and it tries four times, so with several brokers down a send can take longer than the deadline. The flush then ends at the deadline anyway (see above) and the next flush sends the events again. To bound the refresh, set `kafka.metadata.timeout` and `kafka.metadata.retry`. For a slow broker, for instance one behind a TLS handshake on a long link, raise the timeouts:

```yaml
    kafka:
      topic: semaphore-events
      addresses: ["kafka-1:9093"]
      net: {dialTimeout: 20s, readTimeout: 40s, writeTimeout: 20s}
      producer: {timeout: 20s, retry: {max: 2}}
      metadata: {timeout: 30s}
```

An explicit `0` for `retry.max` cannot be told from a missing value: both give one retry.

## Credentials and permissions

Put the login in `kafka.net.sasl` and the certificates in `kafka.net.tls`. The login needs the right to write to the
topic.

## Limits

- The topic must exist, or the brokers must create it.
- A failed send is tried again as a whole: a consumer can see a message twice.

Next: [OpenTelemetry](opentelemetry.md).
