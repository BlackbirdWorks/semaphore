# Slack

Posts a message to a Slack channel when flags change.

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
    kind: slack
    webhookUrl: {fromEnv: SLACK_WEBHOOK_URL}
```

## What arrives

The text `Changes detected in your feature flag file on: <hostname>` and one colored attachment for each flag:
red for deleted, orange for updated, green for created. An updated flag lists its changes:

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
| `kind` | string | required | `slack` |
| `webhookUrl` | secret | required | The incoming webhook URL; `fromEnv`, `fromEnvB64` or `fromFile` |

## Credentials

Create an incoming webhook for the channel in your Slack workspace and keep its URL in an environment variable or a
file. The URL is the credential: anyone who has it can post to the channel. An inline URL is refused.

## Limits

- Each flag shows at most 50 changes, then a line that counts the others.
- A message that fails is not sent again.

Next: [Microsoft Teams](microsoft-teams.md).
