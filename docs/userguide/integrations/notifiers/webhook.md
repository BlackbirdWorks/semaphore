# Webhook

Sends a signed JSON `POST` to an HTTP endpoint when flags change. Use it to start your own automation.

## Example

```yaml
version: 2
connections:
  files: {type: file, path: ./store}
flags:
  sources:
    - {connection: files, key: flags/checkout.yaml}
notifiers:
  flag-changes:
    kind: webhook
    endpointUrl: {fromEnv: CHANGE_WEBHOOK_URL}
    secret: {fromEnv: CHANGE_WEBHOOK_SECRET}
    headers:
      X-Source: {fromEnv: CHANGE_WEBHOOK_SOURCE}
    meta:
      region: eu-west-1
```

## What arrives

A `POST` with `Content-Type: application/json`. `meta` holds the `hostname` of the sender and the `meta` of the
notifier; `flags` holds the flags that were deleted, added and updated (with their old and new value):

```json
{
  "meta": {"hostname": "server01", "region": "eu-west-1"},
  "flags": {
    "deleted": {},
    "added": {
      "test-flag3": {
        "variations": {"Default": "default", "False": "false", "True": "test"},
        "defaultRule": {"name": "defaultRule", "percentage": {"False": 95, "True": 5}}
      }
    },
    "updated": {
      "test-flag2": {"old_value": {"variations": {"Default": false}}, "new_value": {"variations": {"Default": true}}}
    }
  }
}
```

With `secret` set, the request has the header `X-Hub-Signature-256`: the HMAC-SHA256 of the body, as a hex digest,
made with the secret as key. Check it on your side against the body of each request.

## Options

| Key | Type | Default | Meaning |
|---|---|---|---|
| `kind` | string | required | `webhook` |
| `endpointUrl` | secret | required | The URL; `fromEnv`, `fromEnvB64` or `fromFile` |
| `secret` | secret | none | The key of the signature |
| `headers` | map of secrets | none | More request headers; names are sent in their canonical form (two names that differ only in case, such as `x-a` and `X-A`, are refused as one header set twice), and the relay's own `Content-Type` and `X-Hub-Signature-256` replace a header of the same name |
| `meta` | map of strings | none | Added to `meta` in the body |

## Credentials

The URL, the secret and the header values are secret references: an inline value is refused. Always set `secret` and
verify the signature, so that nobody else can post to your automation.

## Limits

- A response with a status of 400 or more is logged; the message is not sent again.
- Every replica of the relay sends its own request.

Next: [Notifiers](README.md).
