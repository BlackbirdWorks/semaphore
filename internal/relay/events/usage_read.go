package events

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"io"
	"log/slog"
	"slices"
	"sync"
	"time"

	"go.opentelemetry.io/otel/codes"
	"go.opentelemetry.io/otel/trace"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage"
)

// usageOpenTimeout bounds one open of a usage store: the default connect timeout of the relay. The open runs under it
// whatever the context of the request that started it.
const usageOpenTimeout = bootstrap.DefaultConnectTimeout

var (
	// ErrNoUsageStore is returned when no exporter of the configuration writes usage to a store.
	ErrNoUsageStore = service.ErrNoUsageStore
	// ErrUnknownUsageStore is returned for the name of an entry that does not write usage to a store.
	ErrUnknownUsageStore = service.ErrUnknownUsageStore
)

// ErrUsageReaderClosed is returned by a read through a reader that left (the entry was removed or changed by a reload,
// or the runtime stopped). It wraps [usage.ErrStore], so the ops routes answer 503 as they do for a store that is down.
var ErrUsageReaderClosed = errors.New("events: usage reader closed")

// ErrUsageOpenPanic is the error of an open whose Open panicked. It wraps nothing of the panic.
var ErrUsageOpenPanic = errors.New("events: usage store open panicked")

// errOpenFailed is the error that a span of a failed open records, with the class of the failure.
var errOpenFailed = errors.New("events: usage store open failed")

// UsageSource is what reads back the counters that an exporter writes: how to open the store of the entry and the
// retentions of the entry. It holds nothing of a kind of store.
type UsageSource struct {
	// Open makes the store and what releases it. The reader calls it at the first read, and again at the next read
	// after a failed open; it never runs two opens of one source at once.
	//   - On error it releases everything it acquired and returns a nil store and a nil closer: nobody closes
	//     what a failed open made.
	//   - The context bounds only the open (the dial, the ping). The store and its client must not keep it: it is
	//     cancelled when the open ends. It is not the context of the request that started the open: it carries a
	//     root span of its own (linked to the span of that request) and nothing else of it.
	//   - It must not panic; when it does, the reader turns the panic into an error of that open.
	//   - The closer is closed once, when the reader leaves.
	Open func(ctx context.Context) (usage.Store, io.Closer, error)
	// Now is the clock of the reader; nil is the wall clock.
	Now func() time.Time
	// Tracing starts the root span of an open; the zero value (tracing off) starts none.
	Tracing tracing.Providers
	// HourlyRetention and DailyRetention are the retentions of the entry, zero for a kind that is off.
	HourlyRetention, DailyRetention time.Duration
	// LastUsedRetention is how long the last use of a flag is kept; zero keeps it for ever.
	LastUsedRetention time.Duration
}

// openResult is what an Open gave.
type openResult struct {
	store  usage.Store
	closer io.Closer
	err    error
}

// opening is one open in flight: the requests that wait for it share it.
type opening struct {
	done chan struct{}
	err  error
}

// lazyReader is the reader of one entry. The store is opened by the first read, like the exporter does: a store
// that is down when the relay starts does not stop the relay, and the next request opens it again. One open runs at a
// time and it belongs to no request: a request that gives up leaves, the open goes on for the next one.
type lazyReader struct {
	source  *UsageSource
	closer  io.Closer
	reader  *usage.Client
	opening *opening
	// logger is the logger of the runtime: the open is background work and logs through it, not through a request.
	logger *slog.Logger
	// secrets are the secret values of the definition, see [ExporterDef].
	secrets  *secretValues
	name     string
	kind     string
	identity string
	// lastClass is the class of the failure that was logged last, empty when the last open worked (or none failed). It
	// is read and written under mu.
	lastClass string
	mu        sync.Mutex
	closed    bool
}

// usageReaders are the readers of the exporters of one generation, in the order of their names.
type usageReaders struct {
	byName map[string]*lazyReader
	names  []string
}

func (l *lazyReader) get(ctx context.Context) (*usage.Client, error) {
	for {
		l.mu.Lock()

		switch {
		case l.closed:
			l.mu.Unlock()

			return nil, fmt.Errorf("%w: %w", usage.ErrStore, ErrUsageReaderClosed)
		case l.reader != nil:
			reader := l.reader
			l.mu.Unlock()

			return reader, nil
		}

		wait := l.opening
		if wait == nil {
			wait = &opening{done: make(chan struct{})}
			l.opening = wait

			// the open belongs to no request: it gets a link to the trace of this one and nothing else
			go l.open(ctx, wait)
		}

		l.mu.Unlock()

		select {
		case <-wait.done:
			if wait.err != nil {
				return nil, wait.err
			}
		case <-ctx.Done():
			return nil, fmt.Errorf("%w: %w", usage.ErrStore, ctx.Err())
		}
	}
}

// open runs the open of the source and publishes the result to the requests that wait for it. The waiters are released
// by a defer, whatever happens: a panic outside the Open of the source (a tracer provider, a logger) is an error of
// this open like a panic of Open itself, so that no request waits for ever and the next read tries again.
func (l *lazyReader) open(request context.Context, wait *opening) {
	// the store that nobody will read closes after the lock is released and the waiters are released: it waits for
	// the network
	var orphan io.Closer

	defer func() {
		close(wait.done)

		if orphan != nil {
			//nolint:errcheck // best-effort close during teardown or error rollback
			_ = orphan.Close()
		}
	}()

	ctx := logctx.With(context.WithoutCancel(request), l.logger)

	// res is filled before any callback around the Open can panic, so that the recovery below still sees the store
	// that the Open acquired
	var (
		res       openResult
		published bool
	)

	if panicguard.Call(ctx, "usage reader open", func() {
		l.callOpen(request, &res)

		orphan = l.publish(res, wait)
		published = true
	}) != nil {
		l.failOpen(wait)

		// a panic before the publication leaves the acquired store with nobody: it closes like any other orphan
		if !published && res.closer != nil {
			orphan = res.closer
		}
	}
}

// publish stores the result of an open under the lock, which a defer releases, and returns the store that nobody will
// read, for the caller to close.
func (l *lazyReader) publish(res openResult, wait *opening) io.Closer {
	l.mu.Lock()
	defer l.mu.Unlock()

	l.opening = nil

	switch {
	case res.err != nil:
		wait.err = fmt.Errorf("%w: %w", usage.ErrStore, res.err)
	case l.closed:
		// the reader left while the store opened: nobody will read it
		wait.err = fmt.Errorf("%w: %w", usage.ErrStore, ErrUsageReaderClosed)

		return res.closer
	default:
		opts := []usage.Option{
			usage.WithHourlyRetention(l.source.HourlyRetention),
			usage.WithDailyRetention(l.source.DailyRetention),
			usage.WithLastUsedRetention(l.source.LastUsedRetention),
		}
		if l.source.Now != nil {
			opts = append(opts, usage.WithClock(l.source.Now))
		}

		l.closer, l.reader = res.closer, usage.New(res.store, opts...)
	}

	return nil
}

// failOpen ends an open that panicked outside the Open of the source: the waiters get a store error, the next read
// opens again.
func (l *lazyReader) failOpen(wait *opening) {
	l.mu.Lock()
	defer l.mu.Unlock()

	if l.opening == wait {
		l.opening = nil
	}

	if l.reader == nil && wait.err == nil {
		wait.err = fmt.Errorf("%w: %w", usage.ErrStore, ErrUsageOpenPanic)
	}
}

// callOpen runs the Open of the source on a context of its own: the values of the request go (its span is replaced by
// a root span that links to it, its logger by the logger of the runtime), the cancellation goes, and the open timeout
// bounds it. A panic of Open is an error of this open, so that the waiting requests are released and the next read
// tries again. The result goes to out as soon as Open returns, so that a panic of a later callback (the end of the
// span, a log line) leaves the acquired store to the caller. A failed open is logged once, with its class, and marks
// the span; neither holds the text of the error, which can carry an address.
func (l *lazyReader) callOpen(request context.Context, out *openResult) {
	detached := logctx.With(context.WithoutCancel(request), l.logger)

	spanName, spanOpts := tracing.Background(
		tracing.ComponentExporter,
		"usage open",
		trace.WithLinks(trace.LinkFromContext(request)),
	)
	ctx, span := l.source.Tracing.Tracer().Start(detached, spanName, spanOpts...)
	ctx, cancel := context.WithTimeout(ctx, usageOpenTimeout)

	defer func() {
		cancel()
		span.End()
	}()

	l.safeOpen(ctx, out)

	if out.err != nil {
		l.reportFailure(ctx, span, out.err)
	} else if l.markReachable() {
		l.logger.LogAttrs(ctx, slog.LevelInfo, "the usage store is reachable again",
			slog.String("exporter", l.name), slog.String("kind", l.kind))
	}
}

// markReachable clears the class of the last logged failure and reports whether there was one.
func (l *lazyReader) markReachable() bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	had := l.lastClass != ""
	l.lastClass = ""

	return had
}

// markFailed keeps the class of a failure and reports whether it differs from the one logged last.
func (l *lazyReader) markFailed(class string) bool {
	l.mu.Lock()
	defer l.mu.Unlock()

	changed := class != l.lastClass
	l.lastClass = class

	return changed
}

// reportFailure marks the span of a failed open, and logs the failure when its class is not the one logged last: a
// store that stays down logs once, not once per request. The class is one of a fixed set; for a panic the type of the
// panic value is the only thing kept of it.
func (l *lazyReader) reportFailure(ctx context.Context, span trace.Span, err error) {
	class := openFailureClass(err)

	attrs := []slog.Attr{
		slog.String("exporter", l.name), slog.String("kind", l.kind), slog.String("class", class),
	}
	if typ := panicType(err); typ != "" {
		attrs = append(attrs, slog.String("type", typ))
	}

	// the code of an answer of the server (a SQLSTATE, a reply word) is part of the class: a missing table and a missing
	// grant are two failures, the same code twice is one
	key := class

	if code, ok := usage.ReplyCode(err); ok {
		attrs = append(attrs, slog.String(service.UsageReplyKey(l.kind), code))
		key += " " + code
	}

	if l.markFailed(key) {
		l.logger.LogAttrs(ctx, slog.LevelError, "the usage store could not be opened", attrs...)
	}

	span.RecordError(fmt.Errorf("%w: %s", errOpenFailed, class))
	span.SetStatus(codes.Error, class)
}

// openFailureClass is the class of the error of an open: timeout, cancelled, panic or unavailable.
func openFailureClass(err error) string {
	switch {
	case errors.Is(err, ErrUsageOpenPanic):
		return "panic"
	case errors.Is(err, context.DeadlineExceeded):
		return "timeout"
	case errors.Is(err, context.Canceled):
		return "cancelled"
	default:
		return "unavailable"
	}
}

// safeOpen calls Open and turns a panic into [ErrUsageOpenPanic]; the panic value can hold anything, so only its type
// is kept.
func (l *lazyReader) safeOpen(ctx context.Context, out *openResult) {
	defer func() {
		if rec := recover(); rec != nil {
			*out = openResult{err: newPanicError(rec)}
		}
	}()

	out.store, out.closer, out.err = l.source.Open(ctx)
}

// close ends the reader: it closes the store that is open, and a store that is still opening when it is called is
// closed by the open. Reads after it fail with [ErrUsageReaderClosed] and never open again.
func (l *lazyReader) close() {
	l.mu.Lock()

	l.closed = true
	closer := l.closer
	l.closer, l.reader = nil, nil
	l.mu.Unlock()

	// the store closes without the lock: it waits for the network, and a read must not wait for it
	if closer != nil {
		//nolint:errcheck // best-effort close during teardown or error rollback
		_ = closer.Close()
	}
}

// syncReaders makes the readers of the exporters that write to a store and publishes them. A reader of an entry that
// did not change is kept. It returns the readers that went: the caller closes them after it released the lock, so that
// the readers are published in the step that publishes the exporters, and two reloads can never publish them in the
// other order. The reload lock is held.
func (r *Runtime) syncReaders(defs []ExporterDef) []*lazyReader {
	old := r.readers.Load()
	next := &usageReaders{byName: map[string]*lazyReader{}}

	for i := range defs {
		def := &defs[i]
		if def.Usage == nil {
			continue
		}

		if prev, ok := old.find(def.Name); ok && prev.identity == def.Identity && prev.secrets.equal(def.built) {
			next.byName[def.Name] = prev
		} else {
			next.byName[def.Name] = &lazyReader{
				source: def.Usage, identity: def.Identity, secrets: def.built, name: def.Name, kind: def.Kind,
				logger: logctx.Component(r.logger, tracing.ComponentExporter),
			}
		}

		next.names = append(next.names, def.Name)
	}

	slices.Sort(next.names)
	r.readers.Store(next)

	if old == nil {
		return nil
	}

	var leaving []*lazyReader

	for name, prev := range old.byName {
		if kept, ok := next.byName[name]; !ok || kept != prev {
			leaving = append(leaving, prev)
		}
	}

	return leaving
}

func (u *usageReaders) find(name string) (*lazyReader, bool) {
	if u == nil {
		return nil, false
	}

	found, ok := u.byName[name]

	return found, ok
}

// UsageReader returns the reader of the usage store of an exporter, with the name of the entry. The empty name is the
// first entry by name. [ErrNoUsageStore] says that there is none; [ErrUnknownUsageStore] that the name is not one.
func (r *Runtime) UsageReader(ctx context.Context, name string) (*usage.Client, string, error) {
	current := r.readers.Load()
	if current == nil || len(current.names) == 0 {
		return nil, "", ErrNoUsageStore
	}

	name = cmp.Or(name, current.names[0])

	found, ok := current.find(name)
	if !ok {
		return nil, "", ErrUnknownUsageStore
	}

	reader, err := found.get(ctx)

	return reader, name, err
}

// UsageKind returns the exporter kind of the entry with the name, and "" for a name that is not one.
func (r *Runtime) UsageKind(name string) string {
	current := r.readers.Load()
	if current == nil {
		return ""
	}

	found, ok := current.find(name)
	if !ok {
		return ""
	}

	return found.kind
}

// UsageStoreNames are the names of the entries that write usage to a store, sorted.
func (r *Runtime) UsageStoreNames() []string {
	current := r.readers.Load()
	if current == nil {
		return nil
	}

	return slices.Clone(current.names)
}

func (r *Runtime) closeReaders() {
	current := r.readers.Swap(nil)
	if current == nil {
		return
	}

	for _, found := range current.byName {
		found.close()
	}
}
