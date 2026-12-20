package events

import (
	"context"
	"errors"
	"fmt"
	"io"
	"time"

	"github.com/blackbirdworks/semaphore/exporter/usagefold"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
)

// errNilClient is the error of a dial that returned a nil client and no error.
var errNilClient = errors.New("events: usage store dial returned no client")

// usageRetention is the retentions of an exporter that writes usage counters; zero is off for a kind of bucket, and
// for the last use it is "never pruned".
type usageRetention struct {
	hourly, daily, lastUsed time.Duration
}

// openUsageStore is the Open of a [UsageSource]: it makes the reader store of an entry and what releases it.
type openUsageStore func(ctx context.Context) (usage.Store, io.Closer, error)

// closeFunc is an [io.Closer] made of a function.
type closeFunc func() error

// Dialed is the result of [DialWithin].
type Dialed[C interface{ Close() }] struct {
	Client C
	Err    error
}

// panicError is the error of a dial or an open that panicked. It is [ErrUsageOpenPanic] for [errors.Is] and keeps the
// type of the panic value, never the value: the value can hold anything.
type panicError struct{ typ string }

// requireUsageEvents refuses an entry that is not of event type usage: the exporters that write counters to a store
// take usage records only. what names the exporter in the message.
func requireUsageEvents(exp *bootstrap.Exporter, what string) error {
	if exp.EventType != EventTypeUsage {
		return settingsError("eventType", "must be usage for "+what)
	}

	return nil
}

// source is the reader source of an entry with these retentions: a builder of a kind gives it its open and the clock.
func (r usageRetention) source(open openUsageStore, now func() time.Time, providers tracing.Providers) *UsageSource {
	return &UsageSource{
		Open:              open,
		Now:               now,
		Tracing:           providers,
		HourlyRetention:   r.hourly,
		DailyRetention:    r.daily,
		LastUsedRetention: r.lastUsed,
	}
}

func (f closeFunc) Close() error { return f() }

// usageRetentions reads the retentions of the entry, with the defaults of the usage exporters. It refuses an entry
// that turns both kinds of bucket off.
func usageRetentions(exp *bootstrap.Exporter) (usageRetention, error) {
	out := usageRetention{
		hourly:   retentionOf(exp.HourlyBuckets, exp.HourlyRetention, usagefold.DefaultHourlyRetention),
		daily:    retentionOf(exp.DailyBuckets, exp.DailyRetention, usagefold.DefaultDailyRetention),
		lastUsed: usagefold.DefaultLastUsedRetention,
	}

	if out.hourly == 0 && out.daily == 0 {
		return usageRetention{}, settingsError("hourlyBuckets", "and dailyBuckets cannot both be false")
	}

	if exp.LastUsedRetention != nil {
		out.lastUsed = time.Duration(*exp.LastUsedRetention)
	}

	return out, nil
}

// retentionOf is the retention of a kind of bucket: zero when it is off.
func retentionOf(on *bool, set *bootstrap.Duration, def time.Duration) time.Duration {
	if on != nil && !*on {
		return 0
	}

	if set != nil {
		return time.Duration(*set)
	}

	return def
}

func (*panicError) Error() string { return ErrUsageOpenPanic.Error() }

func (*panicError) Unwrap() error { return ErrUsageOpenPanic }

// newPanicError is the error of a panic whose recovered value is rec.
func newPanicError(rec any) error { return &panicError{typ: fmt.Sprintf("%T", rec)} }

// panicType is the type of the panic value of an error of [newPanicError], empty for any other error.
func panicType(err error) string {
	if perr, ok := errors.AsType[*panicError](err); ok {
		return perr.typ
	}

	return ""
}

// DialWithin runs a dial that takes no context, on a goroutine of its own, and gives up on it when ctx ends first:
// the open timeout is real, not the connect timeout of the client. It is for every kind of store.
//   - The dial returns its client or an error; the result is in [Dialed]. A nil client without an error is an error.
//   - A panic of the dial is recovered on that goroutine and is the error [ErrUsageOpenPanic] (with the type of the
//     panic value only), the same error as a panic of the open itself.
//   - When ctx ends first, Err is the cause of ctx. A client that the dial makes after that is closed by a goroutine of
//     its own; the caller never sees it.
func DialWithin[C interface{ Close() }](ctx context.Context, dial func() (C, error)) Dialed[C] {
	done := make(chan Dialed[C], 1)

	go func() {
		defer func() {
			if rec := recover(); rec != nil {
				done <- Dialed[C]{Err: newPanicError(rec)}
			}
		}()

		client, err := dial()
		if err == nil && any(client) == nil {
			// a dial that gives neither a client nor an error: nobody can use or close it
			err = errNilClient
		}

		done <- Dialed[C]{Client: client, Err: err}
	}()

	select {
	case got := <-done:
		return got
	case <-ctx.Done():
		go func() {
			// the dial that comes after the caller left has nobody to close its client
			defer func() {
				if v := recover(); v != nil {
					panicguard.Report(ctx, "recovered panic", v)
				}
			}()

			if got := <-done; got.Err == nil {
				got.Client.Close()
			}
		}()

		return Dialed[C]{Err: context.Cause(ctx)}
	}
}
