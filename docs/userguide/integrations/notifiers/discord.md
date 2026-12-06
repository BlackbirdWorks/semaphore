# Discord

Posts a message to a Discord channel when flags change.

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
    kind: discord
    webhookUrl: {fromEnv: DISCORD_WEBHOOK_URL}
```

## What arrives

The text `Changes detected in your feature flag file on: **<hostname>**` and one embed for each flag: red for deleted,
orange for updated, green for created. An updated flag lists its changes:

```text
✏️ Flag "test-flag2" updated by jane
• Flag disabled
• Version set to `1.1`
• Variation `Default` changed from `false` to `"strDefault"`
• Default rule now serves `Default` (was `False` 0%, `True` 100%)
```

## Options

| Key | Type | Default | Meaning |
|---|---|---|---|
| `kind` | string | required | `discord` |
| `webhookUrl` | secret | required | The webhook URL of the channel; `fromEnv`, `fromEnvB64` or `fromFile` |

## Credentials

In the settings of the channel, open Integrations and create a webhook; keep its URL in an environment variable or a
file. The URL is the credential. An inline URL is refused.

## Limits

- A message holds at most 10 embeds: when more flags change, it shows the first 9 and asks you to check the logs for
  the rest.
- Discord limits the size of a message, so the longest change lists are shortened first.
- Each flag shows at most 50 changes, then a line that counts the others.
- A message that fails is not sent again.

Next: [Webhook](webhook.md).
