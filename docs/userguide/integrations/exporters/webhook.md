# Webhook

Sends the events as a signed JSON `POST` to an HTTP endpoint. Use it to feed your own service.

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
    kind: webhook
    endpointUrl: {fromEnv: EVALUATION_WEBHOOK_URL}
    secret: {fromEnv: EVALUATION_WEBHOOK_SECRET}
    headers:
      X-Source: {fromEnv: EVALUATION_WEBHOOK_SOURCE}
    meta:
      region: eu-west-1
```

## What arrives

At each flush the relay sends one `POST` with `Content-Type: application/json`. The body holds the `meta` of the
exporter, with `hostname` added unless you set it, and the events of the batch:

```json
{
  "meta": {"hostname": "relay-1", "region": "eu-west-1"},
  "events": [
    {"kind":"feature","userKey":"u1","creationDate":1617970547,"key":"new-checkout","variation":"enabled","value":true,"default":false,"version":"","source":"SERVER"}
  ]
}
```

With `secret` set, the request has the header `X-Hub-Signature-256`: the HMAC-SHA256 of the body, as a hex digest,
made with the secret as key. Check it on your side before you trust a request.

With `eventType: usage` the `events` list holds usage records, one for each flag used in a window. A record has the fields `kind`, `flagSet`, `key`, `count`, `lastUsed`, `windowStart`, `windowEnd` and `creationDate` (the end of the window in unix seconds):

```json
{"kind":"usage","flagSet":"default","key":"new-checkout","count":42,"lastUsed":"2026-12-09T10:00:42.017Z","windowStart":"2026-12-09T10:00:00.000Z","windowEnd":"2026-12-09T10:01:00.000Z","creationDate":1796810460}
```

## Options

| Key | Type | Default | Meaning |
|---|---|---|---|
| `kind` | string | required | `webhook` |
| `endpointUrl` | secret | required | The URL; `fromEnv`, `fromEnvB64` or `fromFile` |
| `secret` | secret | none | The key of the signature |
| `headers` | map of secrets | none | More request headers; names are sent in their canonical form (two names that differ only in case, such as `x-a` and `X-A`, are refused as one header set twice), and the relay's own `Content-Type` and `X-Hub-Signature-256` replace a header of the same name |
| `meta` | map of strings | none | Sent as `meta` in the body, next to `hostname` |

The exporter also takes the [settings every exporter takes](README.md#settings-every-exporter-takes).

## Credentials

The URL, the secret and the header values are secret references: an inline value is refused. Authentication of the
receiver is yours to define, for example a token in `headers`.

## Limits

- A response with a status of 400 or more makes the send fail, and it is tried again: your endpoint can receive a batch twice.
- A batch can hold up to `maxEventInMemory` events; set `maxBytes` to cap the size of the body.

Next: [Log](log.md).
