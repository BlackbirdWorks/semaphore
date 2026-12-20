# Export Evaluation Data (Exporters)

## Overview

An **exporter** records flag evaluation and tracking events and sends them to external analytics, logging, or storage systems. Bulk exporters (`IsBulk() == true`) buffer events in memory and flush on a timer or buffer limit; streaming exporters (`IsBulk() == false`) send events immediately.

Every integration page below includes examples for both the **Relay Proxy** and the **Go module**.

## Available exporters

- [AWS S3](../integrations/exporters/aws-s3.md): export events to an AWS S3 bucket.
- [MinIO](minio-exporter.md): export events to MinIO or any S3-compatible object store.
- [Azure Blob Storage](../integrations/exporters/azure-blob-storage.md): export events to Azure Blob Storage.
- [File System](../integrations/exporters/file.md): write events to a local directory.
- [Apache Kafka](../integrations/exporters/kafka.md): publish events to a Kafka topic.
- [AWS Kinesis](../integrations/exporters/aws-kinesis.md): publish events to an AWS Kinesis stream.
- [Google Cloud Storage](../integrations/exporters/google-cloud-storage.md): export events to a GCS bucket.
- [Google Cloud Pub/Sub](../integrations/exporters/google-cloud-pubsub.md): publish events to a GCP Pub/Sub topic.
- [Google Cloud BigQuery](../integrations/exporters/google-cloud-bigquery.md): export evaluation and tracking data to BigQuery.
- [AWS SQS](../integrations/exporters/aws-sqs.md): send events to an AWS SQS queue.
- [AWS Redshift](../integrations/exporters/aws-redshift.md): export evaluation and tracking data to AWS Redshift.
- [Webhook](../integrations/exporters/webhook.md): send events to an HTTP webhook.
- [Log](../integrations/exporters/log.md): write events to the application logger.
- [OpenTelemetry](../integrations/exporters/opentelemetry.md): export evaluation events as OpenTelemetry spans.

## Custom exporter

Implement `exporter.Exporter`, the one interface of an exporter, to send events to a custom destination. `IsBulk` returns false to send each event as soon as it is produced, or true to batch events. `Export` receives the events. `logctx.From(ctx)` (package `pkgs/logctx`) gives you the logger of this exporter, already carrying its type (`component=exporter`): log with it, do not take a logger as a parameter. A complete example:

```go
// countExporter counts the events that it receives.
type countExporter struct {
	count atomic.Int64
}

// IsBulk is false: each event is sent as soon as it is produced.
func (*countExporter) IsBulk() bool { return false }

// Export receives the events. The logger of the exporter is in the context.
func (e *countExporter) Export(ctx context.Context, events []exporter.ExportableEvent) error {
	logctx.From(ctx).InfoContext(ctx, "events received", slog.Int("events", len(events)))
	e.count.Add(int64(len(events)))

	return nil
}
```

Pass it to the client in `Config.DataExporters`:

```go
semaphore.DataExporter{Exporter: &countExporter{}, FlushInterval: time.Minute}
```

- `Export(...)` runs on the `AddEvent` caller's goroutine whenever `AddEvent` triggers a flush (immediately for non-bulk exporters, or when a bulk exporter hits its flush threshold—so a slow exporter can delay that caller), and in a background goroutine for `QueueEvents` or timer-triggered flushes.
- `IsBulk()` controls when flushing starts (`false` flushes immediately on every event; `true` waits for `FlushInterval` or `MaxEventInMemory`).

> [!NOTE]
> Want to contribute an exporter? Open a [pull request](https://github.com/BlackbirdWorks/semaphore/pulls).

> [!WARNING]
> Custom exporters plug straight into the Go module, but require rebuilding the relay proxy binary to use them there.
