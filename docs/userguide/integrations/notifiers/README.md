# Notifiers

A notifier sends a message when the flags change: a flag is created, updated or deleted. You declare each one under
`notifiers` in the [bootstrap file](../../relay-proxy/bootstrap-config.md); you can run several at once.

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

## Every kind

| `kind` | Sends to | Page |
|---|---|---|
| `slack` | A Slack channel | [Slack](slack.md) |
| `microsoftteams` | A Microsoft Teams channel | [Microsoft Teams](microsoft-teams.md) |
| `discord` | A Discord channel | [Discord](discord.md) |
| `webhook` | An HTTP endpoint, as signed JSON | [Webhook](webhook.md) |

## What a message holds

A message names the host that sends it and lists each changed flag: created, updated (one line for each change) or
deleted. If a flag has `metadata.updatedBy`, the message adds `by <name>` to the title of the flag. The relay does not
check that value, so set it on every change:

```yaml
dark-mode:
  variations: {enabled: true, disabled: false}
  defaultRule: {variation: enabled}
  metadata:
    updatedBy: jane
```

## Delivery

- Every replica of the relay sends its own message; the message names the host, so you can tell them apart.
- A message that fails is not sent again. Each notifier holds the next 64 changes while it is busy; a notifier that
  stays slow loses the changes beyond that, and the other notifiers are not held up.

Next: [Slack](slack.md).
