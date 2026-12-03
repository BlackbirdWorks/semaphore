package mongostore

import (
	"context"

	"go.mongodb.org/mongo-driver/event"
	"go.opentelemetry.io/contrib/instrumentation/go.mongodb.org/mongo-driver/mongo/otelmongo"

	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// failureText replaces the text of a failed command in the status of its span: the server puts the command in the
// message of an authorisation error ("not authorized on db to execute command { find: ... }").
const failureText = "command failed"

// commandMonitor is the stock OpenTelemetry monitor of the driver with the command attribute off (no filter and no
// document reaches a span), and with the message of the server dropped from the status of a failed command.
func commandMonitor(providers tracing.Providers) *event.CommandMonitor {
	inner := otelmongo.NewMonitor(
		otelmongo.WithTracerProvider(providers.TracerProvider), otelmongo.WithCommandAttributeDisabled(true))

	return &event.CommandMonitor{
		Started:   inner.Started,
		Succeeded: inner.Succeeded,
		Failed: func(ctx context.Context, evt *event.CommandFailedEvent) {
			hidden := *evt
			hidden.Failure = failureText

			inner.Failed(ctx, &hidden)
		},
	}
}
