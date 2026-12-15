package connectcheck

import (
	"context"
	"errors"
	"log/slog"
	"slices"
	"strings"
	"sync"
	"time"

	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
)

// DefaultBound bounds a check whose connection has no connect timeout of its own.
const DefaultBound = 5 * time.Second

// The results.
const (
	// ResultPassed is a check that ended without an error.
	ResultPassed = "passed"
	// ResultFailed is a check that ended with an error, a panic or at its bound.
	ResultFailed = "failed"
	// ResultSkipped is a connection with no safe check: it is checked on its first use.
	ResultSkipped = "skipped"
)

// ErrNotUsed is what a check returns when nothing uses the connection until its bound ends: the result is skipped.
var ErrNotUsed = errors.New("nothing uses the connection")

// Target is one connection to check.
type Target struct {
	// Check is the cheapest authenticated read-only round trip of the kind, through the client the relay uses. It must
	// honour its context. Nil means the kind has no safe check: the connection is reported as skipped.
	Check func(ctx context.Context) error
	// After (optional) gives attributes that are known only when the check ended (what was bound meanwhile); they follow
	// the others in the line. Never a secret.
	After func() []slog.Attr
	// Name is the name in the bootstrap file, Kind its type.
	Name string
	Kind string
	// Endpoint is host:port, or the bucket and the region: built from typed fields, never a URL with credentials.
	Endpoint string
	// Attrs are the attributes that name what uses the connection (an exporter, a segment store) and what the check
	// proves; they come first in every line of the target. Never a secret.
	Attrs []slog.Attr
	// Bound is the longest the check may take: the connect timeout of the connection, [DefaultBound] when zero.
	Bound time.Duration
}

// Result is the outcome of one check.
type Result struct {
	Name string
	Kind string
	// Use is the value of the "use" attribute of the target (flagSource, segments, exporter), empty when it has none.
	Use      string
	Result   string
	Class    Class
	Duration time.Duration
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
			if ctx.Err() != nil {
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
		default:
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

	res := Result{Name: target.Name, Kind: target.Kind, Use: target.use()}

	if target.Check == nil {
		res.Result = ResultSkipped

		log.LogAttrs(ctx, slog.LevelDebug, "connection check skipped: checked on first use", base...)

		return res
	}

	bound := target.Bound
	if bound <= 0 {
		bound = DefaultBound
	}

	checkCtx, cancel := context.WithTimeout(ctx, bound)
	defer cancel()

	start := time.Now()
	done := make(chan error, 1)

	go func() {
		var err error

		panicErr := panicguard.Call(checkCtx, "connection check "+target.Name, func() { err = target.Check(checkCtx) })
		if panicErr != nil {
			err = FailBecause(ClassOther, panicErr)
		}

		done <- err
	}()

	var err error

	select {
	case err = <-done:
	case <-checkCtx.Done():
		err = checkCtx.Err()
	}

	res.Duration = time.Since(start).Round(time.Millisecond)

	if ctx.Err() != nil {
		return res
	}

	if target.After != nil {
		base = append(base, target.After()...)
	}

	return conclude(ctx, &res, &outcome{err: err, bound: checkCtx.Err() != nil, attrs: base})
}

// outcome is what a check ended with.
type outcome struct {
	err   error
	attrs []slog.Attr
	// bound is true when the bound of the check ended before the check did.
	bound bool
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
	if detail := Detail(out.err); res.Class == ClassOther && detail != "" {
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
func (t *Target) use() string {
	for _, attr := range t.Attrs {
		if attr.Key == "use" {
			return attr.Value.String()
		}
	}

	return ""
}
