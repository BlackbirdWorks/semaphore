package connectcheck

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
	"github.com/blackbirdworks/semaphore/pkgs/poller"
)

// DefaultBound bounds a check whose connection has no connect timeout of its own.
const DefaultBound = 5 * time.Second

// DefaultRetryEvery is the pause between two tries of a check that failed with a class that waiting can cure.
const DefaultRetryEvery = 250 * time.Millisecond

// The results.
const (
	// ResultPassed is a check that ended without an error.
	ResultPassed Verdict = "passed"
	// ResultFailed is a check that ended with an error, a panic or at its bound.
	ResultFailed Verdict = "failed"
	// ResultSkipped is a connection with no safe check: it is checked on its first use.
	ResultSkipped Verdict = "skipped"
)

// ErrNotUsed is what a check returns when nothing uses the connection until its bound ends: the result is skipped.
var ErrNotUsed = errors.New("nothing uses the connection")

// Verdict is what a check came to: one of the Result constants. Its text is what the log and the metric label show.
type Verdict string

// Target is one connection to check.
type Target struct {
	// Check is the cheapest authenticated read-only round trip of the kind, through the client the relay uses. It must
	// honour its context. Nil means the kind has no safe check: the connection is reported as skipped.
	Check func(ctx context.Context) error
	// After (optional) gives attributes that are known only when the check ended (what was bound meanwhile); they follow
	// the others in the line. Never a secret.
	After func() []slog.Attr
	// Attempts (optional) is the number of tries a Check that retries by itself made, and it is
	// authoritative; nil means the runner's own count (tries started).
	Attempts func() int
	// Last (optional) is the failure of the latest try of a Check that retries by itself, nil when none failed: the
	// line of a check that hit its bound tells that class, not a timeout.
	Last func() error
	// Started (optional) is called by [Start], before the first try and before anything uses the connection: the state
	// lines of the connection wait.
	Started func()
	// Settled (optional) is called once the line of the target is written, or when ctx ended the check and no line is
	// written. Until then the lines that tell the state changes of the same connection stay quiet: the check is
	// still retrying the failure.
	Settled func()
	// Unused, when not nil, is asked when the bound ends before the check did: true means that nothing uses the
	// connection, so the result is skipped, like a check that returns [ErrNotUsed].
	Unused func() bool
	// Name is the name in the bootstrap file, Kind its type.
	Name string
	Kind string
	// Endpoint is host:port, or the bucket and the region: built from typed fields, never a URL with credentials.
	Endpoint string
	// NotChecked, with a nil Check, says why there is none: one line "connection not checked" tells it, and the result
	// is skipped.
	NotChecked string
	// Attrs are the attributes that name what uses the connection (an exporter, a segment store) and what the check
	// proves; they come first in every line of the target. Never a secret.
	Attrs []slog.Attr
	// Bound is the longest the check may take: the connect timeout of the connection, [DefaultBound] when zero.
	Bound time.Duration
	// RetryEvery is the pause before a new try of a check that failed with a class that waiting can cure (see
	// [WaitCures], and [WaitCuresGated] when Gated): [DefaultRetryEvery] when zero. Only one line is written, when the
	// check passes or its bound ends.
	RetryEvery time.Duration
	// Gated is true for the check of a connection that says startup: wait ([NewGate] sets it): the check is retried
	// for every failure but auth, tls and permission ([WaitCuresGated]). Any other check keeps [WaitCures].
	Gated bool
	// UsedElsewhere says that something else uses the connection, and another target tells of that use: when this
	// check finds that nothing has its own use of the connection ([ErrNotUsed], Unused), no line is written, no result
	// is recorded and the summary does not count it.
	UsedElsewhere bool
}

// Result is the outcome of one check.
type Result struct {
	Name string
	Kind string
	// Endpoint is host:port (or the bucket and the region) of the target, never a URL with credentials.
	Endpoint string
	// Use is the value of the "use" attribute of the target (flagSource, segments, exporter), empty when it has none.
	Use string
	// Exporter is the value of the "exporter" attribute of the target: the exporter whose check it is, else empty.
	Exporter string
	Result   Verdict
	Class    Class
	Duration time.Duration
}

// outcome is what a check ended with.
type outcome struct {
	err   error
	attrs []slog.Attr
	// bound is true when the bound of the check ended before the check did.
	bound bool
}

// Start calls Started of each target that has a check. The caller runs it before anything that can use the
// connections, then [Run]: a failure that comes first is already quiet.
func Start(targets []Target) {
	for i := range targets {
		if targets[i].Started != nil && targets[i].Check != nil {
			targets[i].Started()
		}
	}
}

// Run checks the targets at the same time and logs one line for each and a summary line when every check ended. A
// failure
// is a warning and never an error of Run. The logger is the one of ctx. record, when not nil, gets each result. Run
// returns when every check ended or ctx is done; it logs nothing after ctx is done.
func Run(ctx context.Context, targets []Target, record func(*Result)) {
	var (
		wg      sync.WaitGroup
		mu      sync.Mutex
		results = make([]Result, 0, len(targets))
	)

	for i := range targets {
		wg.Go(func() {
			res := one(ctx, &targets[i])
			if ctx.Err() != nil || res.Result == "" {
				return
			}

			mu.Lock()

			results = append(results, res)
			mu.Unlock()

			if record != nil {
				record(&res)
			}
		})
	}

	wg.Wait()

	if ctx.Err() != nil {
		return
	}

	var passed, failed, skipped int

	for i := range results {
		switch results[i].Result {
		case ResultPassed:
			passed++
		case ResultFailed:
			failed++
		case ResultSkipped:
			skipped++
		}
	}

	logctx.From(ctx).LogAttrs(ctx, slog.LevelInfo, "connections checked",
		slog.Int("passed", passed), slog.Int("failed", failed), slog.Int("skipped", skipped))
}

func one(ctx context.Context, target *Target) Result {
	log := logctx.From(ctx)

	base := append(slices.Clone(target.Attrs),
		slog.String("connection", target.Name), slog.String("kind", target.Kind),
		slog.String("endpoint", target.Endpoint))

	res := Result{
		Name:     target.Name,
		Kind:     target.Kind,
		Endpoint: target.Endpoint,
		Use:      target.use(),
		Exporter: target.attr("exporter"),
	}

	if target.Check == nil {
		res.Result = ResultSkipped

		if target.NotChecked != "" {
			log.LogAttrs(ctx, slog.LevelInfo, "connection not checked",
				append(base, slog.String("reason", target.NotChecked))...)

			return res
		}

		log.LogAttrs(ctx, slog.LevelDebug, "connection check skipped: checked on first use", base...)

		return res
	}

	bound := target.Bound
	if bound <= 0 {
		bound = DefaultBound
	}

	checkCtx, cancel := context.WithTimeout(ctx, bound)
	defer cancel()

	//nolint:forbidigo // leaf pkgs package cannot import modules/core/clock; measures real check duration
	start := time.Now()
	done := make(chan error, 1)

	var (
		tries atomic.Int32
		last  atomic.Pointer[error]
	)

	go func() {
		done <- retry(checkCtx, target, &tries, &last)
	}()

	bounded, err, recordedFailure := await(checkCtx, target, done, &last)

	res.Duration = time.Since(start).Round(time.Millisecond)

	if ctx.Err() != nil {
		// no line is written, but a target that Start marked is settled all the same
		if target.Settled != nil {
			target.Settled()
		}

		return res
	}

	if target.After != nil {
		base = append(base, target.After()...)
	}

	attempts := int(tries.Load())
	if target.Attempts != nil {
		attempts = target.Attempts() // the target counts its own tries (the dials it started): authoritative
	}

	base = append(base, slog.Int("attempts", max(attempts, 1)))

	// settled first: whoever sees the line sees the state settled
	if target.Settled != nil {
		target.Settled()
	}

	if target.UsedElsewhere && errors.Is(err, ErrNotUsed) {
		return Result{}
	}

	return conclude(ctx, &res, &outcome{
		err: err, bound: bounded && last.Load() == nil && recordedFailure == nil, attrs: base,
	})
}

// await waits for the check to end, or for its bound, and tells whether the bound ended it, with the error of the check
// and the failure that the target holds (Target.Last, nil when none). The bound that ends the check first gives the
// cause that [boundCause] picks. The failure of the target is read once, so that what decides the cause and what
// decides the result are the same value.
func await(
	checkCtx context.Context, target *Target, done <-chan error, last *atomic.Pointer[error],
) (bool, error, error) {
	var (
		err     error
		bounded bool // the bound ended the check before it ended itself
	)

	select {
	case err = <-done:
		// the check ended on the bound itself: the same precedence as the exit below, whichever is seen first
		bounded = checkCtx.Err() != nil && errors.Is(err, checkCtx.Err())
	case <-checkCtx.Done():
		err, bounded = checkCtx.Err(), true
	}

	// a check that only learns at its bound that nothing uses the connection has not returned yet: the target is asked,
	// so that the deadline does not hide the answer
	if bounded && target.Unused != nil && target.Unused() {
		return false, ErrNotUsed, nil
	}

	// the target keeps retrying until its check returns
	var recordedFailure error
	if checkCtx.Err() != nil && target.Last != nil {
		recordedFailure = target.Last()
	}

	if bounded {
		err = boundCause(err, lastError(last), recordedFailure)
	}

	return bounded, err, recordedFailure
}

// lastError is the failure that last holds, nil when none.
func lastError(last *atomic.Pointer[error]) error {
	if failed := last.Load(); failed != nil {
		return *failed
	}

	return nil
}

// boundCause is the error of a check whose bound ended before it did: the last failure tells more than the bound (a
// refused address stays refused, a store that is still loading stays loading).
func boundCause(bound, last, targetLast error) error {
	switch {
	case last != nil && ClassOf(last) != ClassOther:
		return last
	case targetLast != nil:
		return targetLast
	case last != nil:
		return last
	}

	return bound
}

// retry runs the check until it passes, fails with a class that no waiting cures, or ctx ends. It writes nothing.
func retry(ctx context.Context, target *Target, tries *atomic.Int32, last *atomic.Pointer[error]) error {
	pause := target.RetryEvery
	if pause <= 0 {
		pause = DefaultRetryEvery
	}

	for {
		var err error

		tries.Add(1) // counted when the try starts, so a try still running at the bound is counted

		panicErr := panicguard.Call(ctx, "connection check "+target.Name, func() { err = target.Check(ctx) })
		if panicErr != nil {
			return FailBecause(ClassOther, panicErr)
		}

		if err == nil || errors.Is(err, ErrNotUsed) || !target.waitCures(ClassOf(err)) {
			return err
		}

		if ctx.Err() != nil {
			// the bound aborted this try: the failure before it is the cause
			if previous := last.Load(); previous != nil {
				return *previous
			}

			return err
		}

		last.Store(&err)

		if poller.Wait(ctx, pause, nil) != nil {
			return err // the bound ended
		}
	}
}

// WaitCures is true for the classes of a store that is not routeable yet (refused, dns, timeout): waiting can cure
// them. It is the rule of a connection that does not wait at start-up (startup: skip), whose failure is logged as soon
// as it is known to be of another class.
func WaitCures(class Class) bool {
	return slices.Contains([]Class{ClassRefused, ClassDNS, ClassTimeout}, class)
}

// WaitCuresGated is the rule of the gated start-up wait of a startup: wait connection: every class that waiting can
// cure, so a store that is still starting (a reset, LOADING, CLUSTERDOWN, any other answer) is waited for. A refused
// login, a failed TLS verification and a command that the ACL forbids are permanent: waiting does not cure a
// misconfiguration, so they end the start at once.
func WaitCuresGated(class Class) bool {
	return !slices.Contains([]Class{ClassAuth, ClassTLS, ClassPermission}, class)
}

// waitCures is the rule of the target: the gated one for a gated target.
func (t *Target) waitCures(class Class) bool {
	if t.Gated {
		return WaitCuresGated(class)
	}

	return WaitCures(class)
}

// conclude logs the result of a check that ended and fills res.
func conclude(ctx context.Context, res *Result, out *outcome) Result {
	log := logctx.From(ctx)

	if errors.Is(out.err, ErrNotUsed) {
		res.Result = ResultSkipped

		log.LogAttrs(ctx, slog.LevelDebug, "connection check skipped: nothing uses the connection", out.attrs...)

		return *res
	}

	if out.err == nil {
		res.Result = ResultPassed
		log.LogAttrs(ctx, slog.LevelInfo, "connection check passed",
			append(out.attrs, slog.Duration("duration", res.Duration))...)

		return *res
	}

	res.Result, res.Class = ResultFailed, ClassOf(out.err)
	if out.bound && res.Class == ClassOther {
		res.Class = ClassTimeout
	}

	cause := Cause(res.Class)
	if detail := Detail(out.err); (res.Class == ClassOther || res.Class == ClassWaiting) && detail != "" {
		cause += " (" + detail + ")"
	}

	log.LogAttrs(ctx, slog.LevelWarn, "connection check failed",
		append(out.attrs, slog.Duration("duration", res.Duration),
			slog.String("error", string(res.Class)), slog.String("cause", cause))...)

	return *res
}

// Join returns the addresses as one endpoint text.
func Join(addresses []string) string { return strings.Join(addresses, ",") }

// use is the value of the "use" attribute of the target.
func (t *Target) use() string { return t.attr("use") }

// attr is the value of the attribute of the target with the key, empty when it has none.
func (t *Target) attr(key string) string {
	for _, attr := range t.Attrs {
		if attr.Key == key {
			return attr.Value.String()
		}
	}

	return ""
}
