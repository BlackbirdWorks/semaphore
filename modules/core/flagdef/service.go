package flagdef

import (
	"context"
	"errors"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/ffcontext"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef/internal/nikunjycache"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef/internal/queryregistry"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef/internal/scheduledmemo"
	"github.com/blackbirdworks/semaphore/modules/core/legacy"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/pkgs/nilguard"
	"github.com/blackbirdworks/semaphore/pkgs/spanattr"
)

// Service owns the state that evaluating and validating flags needs, so that no package-level
// variable holds it: the parsed nikunjy queries, the memo of the scheduled rollouts and the
// compiled JsonLogic queries.
//
// A client creates one Service and hands it to everything that validates or evaluates its flags
// (the cache that validates the flags it loads, and the evaluations through Context.Service). Two
// Services never share state, so the clients of a process (e.g. the flag sets of the relay proxy)
// neither contend on each other nor evict each other's entries. A Service is safe for concurrent
// use. Its caches are released when it is garbage collected; Close releases them earlier.
type Service struct {
	nikunjy *nikunjycache.Cache
	// logger receives the errors of the evaluation (a query that does not parse or panics, ...).
	logger *slog.Logger
	// segments defines the segments that the rules can use, nil when none is configured.
	segments *segment.Catalog
	// spanRefusals are the header names that the operator refuses on span attributes besides the built-in ones.
	spanRefusals *spanattr.Refusals
	// legacy reports, once, the use of a legacy name that the evaluation reads (the legacy
	// evaluation context attribute).
	legacy    *legacy.Warner
	scheduled scheduledmemo.Memo[ScheduledStep, InternalFlag]
	// compiled memoizes the compiled form of the queries of rules that were not validated, see compiledQuery.
	compiled sync.Map // map[string]*ResolvedQuery
	// queries holds the compiled queries of the validated rules, until their rules are collected.
	queries queryregistry.Registry[ResolvedQuery]
	// compilations counts the compiled query texts, see [Stats].
	compilations atomic.Uint64
	// failures bounds the log lines of the queries that fail, see logFailure.
	failures failureBudget
}

// ServiceOption customizes the Service that NewService creates.
type ServiceOption func(*Service)

// WithLogger sets the logger of the Service. Without it the Service does not log.
func WithLogger(logger *slog.Logger) ServiceOption {
	return func(s *Service) {
		if logger != nil {
			s.logger = logger
		}
	}
}

// WithSegments sets the definitions of the segments that the rules of the flags can use. A rule that uses another
// segment is accepted, with a warning in the log, and the segment matches nobody.
func WithSegments(catalog *segment.Catalog) ServiceOption {
	return func(s *Service) { s.segments = catalog }
}

// WithSpanRefusals sets the header names that the operator refuses on the span attributes of a flag, besides the
// built-in ones: a flag that asks for one is invalid.
func WithSpanRefusals(refusals *spanattr.Refusals) ServiceOption {
	return func(s *Service) { s.spanRefusals = refusals }
}

// errNoService is reported by the evaluations that were not given a Service.
var errNoService = errors.New("no flag.Service: pass the Service of the client in flag.Context.Service")

// NewService creates an empty Service.
func NewService(opts ...ServiceOption) *Service {
	svc := &Service{
		nikunjy: nikunjycache.New(),
		logger:  nilguard.Discard(),
	}
	for _, opt := range opts {
		opt(svc)
	}

	svc.legacy = legacy.NewWarner(func(kind, message string) {
		svc.logger.LogAttrs(
			context.Background(),
			slog.LevelWarn,
			"legacy configuration setting used",
			slog.String("legacyName", kind),
			slog.String("warning", message),
		)
	})

	return svc
}

// Close releases the memoized queries and flags. The Service stays usable: it rebuilds what it
// needs on the next use.
func (s *Service) Close() {
	if s == nil {
		return
	}

	s.nikunjy.Reset()
	s.scheduled.Clear()
	s.compiled.Clear()
	s.queries.Reset()
}

// evaluationDate is the date of an evaluation: the currentDateTime of the context, or the clock.
// It also reports, once, that the context uses the legacy attribute name.
func (s *Service) evaluationDate(ctx ffcontext.Context) time.Time {
	specifics := ctx.ExtractProtectedFields()
	if specifics.UsedLegacyKey {
		s.legacy.Warn(legacy.KindEvaluationContext, "the evaluation context attribute \""+
			ffcontext.LegacyReservedKey+"\" is a legacy name, it is still accepted but \""+
			ffcontext.ReservedKey+"\" is preferred")
	}

	if specifics.CurrentDateTime == nil {
		return clock.Now()
	}

	return *specifics.CurrentDateTime
}
