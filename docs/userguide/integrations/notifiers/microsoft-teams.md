# Microsoft Teams

Posts a message to a Microsoft Teams channel when flags change.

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
    kind: microsoftteams
    webhookUrl: {fromEnv: TEAMS_WEBHOOK_URL}
```

## What arrives

An adaptive card with the title `Semaphore` and one text block that lists the changes. Teams cards cannot show
inline code, so names and values are plain text:

```text
Changes detected in your feature flag file on: server01
 * ❌ Flag test-flag deleted
 * 🆕 Flag test-flag3 created by jane
 * ✏️ Flag test-flag2 updated by jane
   * Flag disabled
   * Version set to 1.1
   * Variation Default changed from false to true
```

## Options

| Key | Type | Default | Meaning |
|---|---|---|---|
| `kind` | string | required | `microsoftteams` |
| `webhookUrl` | secret | required | The webhook URL of the channel; `fromEnv`, `fromEnvB64` or `fromFile` |

## Credentials

Create an incoming webhook (a Workflows webhook) for the channel in Teams and keep its URL in an environment variable
or a file. The URL is the credential. An inline URL is refused.

## Limits

- Each flag shows at most 50 changes, then a line that counts the others.
- A request that takes more than 5 seconds is given up, and not sent again.

Next: [Discord](discord.md).
