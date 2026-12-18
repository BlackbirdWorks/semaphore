package mongostore

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"strings"

	"go.mongodb.org/mongo-driver/v2/mongo"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/mongoclient"
)

// classify maps the error of a command to the results of [objectstore.ObjectStore]. A context that has ended is its own
// cause, so that the reader tells a cancellation and a deadline from a failure of the database. A refused
// credential or permission does not pass by a retry. A timer of the driver that ends is the deadline. Everything else
// may pass by itself. No result holds the error of
// the driver: it names the hosts of the URI.
func classify(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return fmt.Errorf("classify read: %w", storekit.EndedFailure(ctx))
	}

	if errors.Is(err, mongoclient.ErrSecondary) {
		return &objectstore.FetchError{Err: ErrSecondary, Reason: objectstore.ReasonError, Retryable: true}
	}

	logShape(ctx, err)

	if mongoclient.Refused(err) {
		return &objectstore.FetchError{Err: ErrAccessRefused, Reason: objectstore.ReasonDenied}
	}

	// the driver has its own timers (the selection of a server, the network): one of them can end the call a moment
	// before the deadline of the context does, and it is the same deadline for the reader
	if mongo.IsTimeout(err) {
		return &objectstore.FetchError{Err: context.DeadlineExceeded, Reason: objectstore.ReasonError, Retryable: true}
	}

	return &objectstore.FetchError{Err: ErrUnavailable, Reason: objectstore.ReasonError, Retryable: true}
}

// logShape logs, at DEBUG, the Go types of the chain of a failed command: no text of the driver, which names hosts. It
// shows how the driver wrapped a failure that the class does not tell apart (a login refused or a lost network).
func logShape(ctx context.Context, err error) {
	logger := logctx.From(ctx)
	if !logger.Enabled(ctx, slog.LevelDebug) {
		return
	}

	var chain []string

	for cause := err; cause != nil; cause = errors.Unwrap(cause) {
		chain = append(chain, fmt.Sprintf("%T", cause))
	}

	logger.LogAttrs(ctx, slog.LevelDebug, "mongodb command failed", slog.String("chain", strings.Join(chain, " > ")))
}
