# Notifiers

A **notifier** sends an alert when the flag configuration changes: a message to Slack, Discord or Microsoft Teams, or a
call to a webhook. Unlike [exporters](exporter.md), which record evaluations, notifiers only react to changes.

## Example

```yaml
notifiers:
  team-chat:
    kind: slack
    webhookUrl: {fromEnv: SLACK_WEBHOOK_URL}
```

Kinds on the relay proxy: `slack`, `microsoftteams`, `discord` and `webhook`. The Go module also has `Log`. Setup
examples are in [Configure notifiers](../integrations/notifiers/README.md).

- The relay calls every notifier when a new generation of the [control plane](control-plane-polling.md) changes flags.
  In the Go module, a [retriever](retriever.md) poll that detects a change does the same.
- The key is `webhookUrl`; `slackWebhookUrl` is not accepted.
- Each instance sends its own notification, so several relay instances notify several times. Webhook and chat messages
  carry the instance `hostname`.

See [events and notifiers](events-and-notifiers.md) for queues and what is dropped.
