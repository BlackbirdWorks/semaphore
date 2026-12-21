package relaycore

import (
	"context"
	"log/slog"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/poller"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// scheduleTick is how often the relay looks at the clock for the flags that depend on the date: a scheduled step or an
// experimentation window reaches its streaming clients within this time of its date. One look is a read of the dates
// of the flags that have any (see [flagruntime.Engine.ScheduleTick]): it costs nothing for the others.
const scheduleTick = time.Second

// scheduleOperation is the operation of the root span of a tick that found a change: the span is named
// "schedule tick", the component first.
const scheduleOperation = "tick"

// runSchedule is the loop of the schedule ticks, owned by the run context: each tick hands the time of the clock to
// the engine, which queues one change for each flag set where a scheduled step took effect since the previous tick.
// The pass is a root span of its own (never a child of a request).
func (c *Core) runSchedule(ctx context.Context) {
	log := logctx.Component(c.log, tracing.ComponentSchedule)
	// the first tick runs at once: it records the time the loop starts, so that a step that falls before the first
	// interval has passed is still news for the streams (the engine's first tick only records its time)
	cfg := poller.Config{
		Interval:  scheduleTick,
		Immediate: true,
		Wake:      nil,
		Wait:      nil,
		Rand:      nil,
		Ticks:     nil,
		Backoff: poller.Backoff{
			Rand:   nil,
			Base:   0,
			Factor: 0,
			Max:    0,
			Floor:  0,
		},
		Spread:      0,
		MinWait:     0,
		StartSpread: 0,
	}

	if c.scheduleWait != nil {
		cfg.Wait = c.scheduleWait
	}

	err := poller.Run(ctx, &cfg, func(ctx context.Context) error {
		// a tick that finds nothing is not worth a span a second: the root span marks the ticks that queued a change
		if sets := c.engine.ScheduleTick(c.now()); sets > 0 {
			spanName, spanOpts := tracing.Background(
				tracing.ComponentSchedule,
				scheduleOperation,
				trace.WithAttributes(attribute.Int("semaphore.schedule.flagsets", sets)),
			)
			pass, span := c.tracing.Tracer().Start(ctx, spanName, spanOpts...)
			log.LogAttrs(pass, slog.LevelDebug, "scheduled changes took effect", slog.Int("flagSets", sets))
			span.End()
		}

		return nil
	})
	if err != nil && ctx.Err() == nil {
		log.LogAttrs(context.WithoutCancel(ctx), slog.LevelError, "the schedule loop did not run", slogkit.Err(err))
	}
}
