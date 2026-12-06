package events

import (
	"context"
	"io"
	"time"

	"github.com/blackbirdworks/semaphore/exporter/usagefold"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
)

// requireUsageEvents refuses an entry that is not of event type usage: the exporters that write counters to a store
// take usage records only. what names the exporter in the message.
func requireUsageEvents(exp *bootstrap.Exporter, what string) error {
	if exp.EventType != EventTypeUsage {
		return settingsError("eventType", "must be usage for "+what)
	}

	return nil
}

// usageRetention is the retentions of an exporter that writes usage counters; zero is off for a kind of bucket, and
// for the last use it is "never pruned".
type usageRetention struct {
	hourly, daily, lastUsed time.Duration
}

// openUsageStore is the Open of a [UsageSource]: it makes the reader store of an entry and what releases it.
type openUsageStore func(ctx context.Context) (usage.Store, io.Closer, error)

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

// closeFunc is an [io.Closer] made of a function.
type closeFunc func() error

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
