package events

import (
	"context"
	"encoding/base64"
	"encoding/json/v2"
	"errors"
	"fmt"
	"log/slog"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/poller"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// minScrubLength is the length under which a secret is not looked for in the messages of errors: a short value
// would hide ordinary text. Such a secret is still never logged by this package.
const minScrubLength = 8

// ErrExporterPanicked is matched by the error that stands for the panic of an exporter. The engine manager treats
// it like any failed flush.
var ErrExporterPanicked = errors.New("events: the exporter panicked")

// lastError is an atomically readable [ErrorClass]. The zero value reads as [ErrorNone].
type lastError struct{ v atomic.Pointer[ErrorClass] }

// nameStats are the cumulative counters of one exporter name. They live as long as the dispatcher: a reload that
// replaces the instance of the name does not reset them.
type nameStats struct {
	// unfinished are the instances of the name that were launched and not finalized yet, the draining ones included:
	// the sum of their live usage counts plus usageLost is the count of the name, read in one step under mu.
	unfinished map[*managed]struct{}
	// (guarded by mu, like usageLost)
	last     lastError
	handed   atomic.Uint64
	exported atomic.Uint64
	handoff  atomic.Uint64
	drain    atomic.Uint64
	failures atomic.Uint64
	// blocked and exhausted count the events dropped by the block deadline and by the spent retry.
	blocked   atomic.Uint64
	exhausted atomic.Uint64
	// skipped counts the events the exporter skipped as it delivered the rest of their batch.
	skipped    atomic.Uint64
	flushes    atomic.Uint64
	flushNanos atomic.Int64
	// mu guards the fold of the drops of a finished manager into mgrDropped, against a reader that adds the
	// drops of the managers still running.
	mu         sync.Mutex
	mgrDropped uint64
	// usageLost is the usage counts that the instances of the name that finished lost for good, each counted once.
	usageLost int64
}

// instanceStats are the counters of one instance of an exporter: what it needs to tell, when it closes, which
// events were not delivered.
type instanceStats struct {
	handed   atomic.Uint64
	exported atomic.Uint64
	handoff  atomic.Uint64
	// taken is the number of events that the manager took: its queue holds them or it dropped them.
	taken atomic.Uint64
	// blocked and exhausted are the drops of the block deadline and of the spent retry.
	blocked   atomic.Uint64
	exhausted atomic.Uint64
	skipped   atomic.Uint64
}

// countingExporter wraps an exporter to count what it exports, to hide its secrets from its errors, and to keep a
// panic of it from killing the relay. It is an [exporter.Exporter], the interface every engine exporter implements.
type countingExporter struct {
	// failures throttles the log of a failure that goes on: a line for a new class or a changed message, a reminder
	// now and then, not one line for each flush.
	failures failureLog
	// checking (optional) is true while the start check of the connection still retries: no failure line meanwhile.
	checking *atomic.Bool
	// flushAt is when the flush number flushID made its first attempt.
	flushAt time.Time
	inner   exporter.Exporter
	// rnd is the source of the jitter of the retry waits, injected; set with the fields below when the instance is
	// launched, before the manager runs.
	rnd func() float64
	// halt is closed when the drain deadline of the exporter passed: it ends the retries.
	halt <-chan struct{}
	// wait is the pause between the retries and now the clock of their budget, injected.
	wait poller.Waiter
	now  func() time.Time
	name *nameStats
	// instance counts what this instance exported.
	instance *instanceStats
	// secrets are the forms of the secret values the errors of the exporter must not show.
	secrets []string
	// tracing, exporterName and kind describe the flush span; the zero providers mean tracing is off.
	tracing      tracing.Providers
	exporterName string
	kind         string
	pipe         Pipeline
	flushID      uint64
	flushMu      sync.Mutex
	panicLogged  atomic.Bool
	// delivered is set by the first flush of the instance that passed: it logs one line.
	delivered atomic.Bool
}

// redactedError is an error whose message hides the secrets of the exporter. It still unwraps to the cause, so
// [errors.Is] and [errors.As] keep working.
type redactedError struct {
	err error
	msg string
}

// classify gives the class of an error. The message is never kept: it could carry a secret.
func classify(err error) ErrorClass {
	switch {
	case err == nil:
		return ErrorNone
	case errors.Is(err, ErrExporterPanicked):
		return ErrorPanic
	case errors.Is(err, exporter.ErrReadOnly):
		return ErrorReadOnly
	case errors.Is(err, context.DeadlineExceeded):
		return ErrorTimeout
	case errors.Is(err, context.Canceled):
		return ErrorCanceled
	default:
		return ErrorOther
	}
}

func (l *lastError) set(class ErrorClass) { l.v.Store(&class) }

func (l *lastError) get() ErrorClass {
	if class := l.v.Load(); class != nil {
		return *class
	}

	return ErrorNone
}

// IsBulk implements [exporter.Exporter].
func (c *countingExporter) IsBulk() bool { return c.inner.IsBulk() }

// String implements [fmt.Stringer]: the wrapper holds an exporter and secrets, it prints neither.
func (*countingExporter) String() string { return bootstrap.RedactedValue }

// GoString implements [fmt.GoStringer].
func (*countingExporter) GoString() string { return bootstrap.RedactedValue }

// Format implements [fmt.Formatter].
//
//nolint:errcheck // fmt.State.Write errors cannot be returned from Format
func (*countingExporter) Format(f fmt.State, _ rune) { _, _ = f.Write([]byte(bootstrap.RedactedValue)) }

// Export implements [exporter.Exporter]: it exports the batch, retrying a failure (see exportBatch). The byte limit is
// the engine manager's: it hands the exporter batches that respect it.
func (c *countingExporter) Export(ctx context.Context, events []exporter.ExportableEvent) error {
	ctx, span := c.startFlush(ctx, events)
	err := c.exportBatch(ctx, events)

	span.end(ctx, err)

	return err
}

// attempt makes one call of the exporter and counts it.
func (c *countingExporter) attempt(ctx context.Context, events []exporter.ExportableEvent) error {
	start := clock.Start()
	skips := &exporter.SkipCounter{}
	err := c.call(exporter.WithSkipCounter(ctx, skips), events)
	elapsed := clock.Since(start)

	stats := c.name
	stats.flushes.Add(1)
	stats.flushNanos.Add(elapsed.Nanoseconds())
	stats.last.set(classify(err))

	if err != nil {
		stats.failures.Add(1)

		return c.scrub(err)
	}

	logger := logctx.From(ctx)

	if ended := c.failures.end(); ended.told {
		logger.LogAttrs(
			ctx,
			slog.LevelInfo,
			"the exporter exports again: the failure that was logged has ended",
			slog.Int(
				"failedFlushes",
				ended.failed,
			),
			slog.Duration("failedFor", c.clockNow().Sub(ended.since).Round(time.Second)),
		)
	}

	if c.delivered.CompareAndSwap(false, true) {
		logger.LogAttrs(ctx, slog.LevelInfo, "the exporter delivered its first batch",
			slog.Int("events", len(events)), slog.Duration("duration", elapsed.Round(time.Millisecond)))
	}

	// the events the exporter skipped are not exported: they are counted as dropped (reason skipped)
	skipped := min(uint64(max(skips.Count(), 0)), uint64(len(events)))
	count := uint64(len(events)) - skipped
	c.instance.exported.Add(count)
	stats.exported.Add(count)
	c.instance.skipped.Add(skipped)
	stats.skipped.Add(skipped)

	return nil
}

// call runs the exporter and turns a panic into an error: the engine manager runs the flush in a goroutine of
// its own, where a panic would end the process.
func (c *countingExporter) call(
	ctx context.Context,
	events []exporter.ExportableEvent,
) (err error) {
	defer func() {
		rec := recover()
		if rec == nil {
			return
		}

		// the value of a panic can carry a secret: only its type is kept
		if c.panicLogged.CompareAndSwap(false, true) {
			logctx.From(ctx).LogAttrs(ctx, slog.LevelError, "the exporter panicked: the flush is treated as failed",
				slog.String("type", fmt.Sprintf("%T", rec)))
		}

		err = fmt.Errorf("%w: %T", ErrExporterPanicked, rec)
	}()

	err = c.inner.Export(ctx, events)
	if err != nil {
		return fmt.Errorf("run the exporter: %w", err)
	}

	return nil
}

func (e *redactedError) Error() string { return e.msg }

func (e *redactedError) Unwrap() error { return e.err }

// scrub hides the secrets of the exporter in the message of err.
func (c *countingExporter) scrub(err error) error {
	if len(c.secrets) == 0 {
		return err
	}

	msg := err.Error()

	scrubbed := redactForms(c.secrets, msg)
	if scrubbed == msg {
		return err
	}

	return &redactedError{err: err, msg: scrubbed}
}

// redactForms replaces each of forms in text by [bootstrap.RedactedValue].
func redactForms(forms []string, text string) string {
	for _, form := range forms {
		text = strings.ReplaceAll(text, form, bootstrap.RedactedValue)
	}

	return text
}

// scrubForms returns the forms a secret can take in an error message: raw, escaped for JSON, a query or a path,
// and base64 (both alphabets, padded or not). Secrets shorter than [minScrubLength] give none. The longest forms
// come first, so that a form that contains another is replaced whole.
func scrubForms(secrets []string) []string {
	seen := map[string]struct{}{}

	var forms []string

	add := func(form string) {
		if len(form) < minScrubLength {
			return
		}

		if _, dup := seen[form]; !dup {
			seen[form] = struct{}{}
			forms = append(forms, form)
		}
	}

	addForms := func(secret string) {
		if len(secret) < minScrubLength {
			return
		}

		add(secret)
		add(url.QueryEscape(secret))
		add(url.PathEscape(secret))

		for _, escapeHTML := range []bool{true, false} {
			add(jsonEscaped(secret, escapeHTML))
		}

		raw := []byte(secret)
		add(base64.StdEncoding.EncodeToString(raw))
		add(base64.RawStdEncoding.EncodeToString(raw))
		add(base64.URLEncoding.EncodeToString(raw))
		add(base64.RawURLEncoding.EncodeToString(raw))
	}

	for _, secret := range secrets {
		addForms(secret)
		addAuthCredentialForms(secret, addForms)
	}

	slices.SortStableFunc(forms, func(a, b string) int { return len(b) - len(a) })

	return forms
}

func addAuthCredentialForms(secret string, addForms func(string)) {
	trimmed := strings.TrimSpace(secret)

	scheme, rest, found := strings.Cut(trimmed, " ")
	if !found {
		return
	}

	cred := strings.TrimSpace(rest)

	switch {
	case strings.EqualFold(scheme, "bearer"):
		addForms(cred)
	case strings.EqualFold(scheme, "basic"):
		addForms(cred)

		decoded, err := base64.StdEncoding.DecodeString(cred)
		if err == nil {
			if _, pass, ok := strings.Cut(string(decoded), ":"); ok {
				addForms(pass)
			}
		}
	}
}

// jsonEscaped returns the content of the JSON string that encodes secret.
func jsonEscaped(secret string, escapeHTML bool) string {
	opts := jsonkit.Readable()
	if escapeHTML {
		opts = jsonkit.Wire()
	}

	encoded, err := json.Marshal(secret, opts)
	if err != nil {
		return ""
	}

	return string(encoded[1 : len(encoded)-1])
}
