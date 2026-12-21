package stream

import (
	"log/slog"
	"maps"
	"time"

	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/pkgs/jitter"
	"github.com/blackbirdworks/semaphore/pkgs/nilguard"
)

// defaultSSEHeartbeatInterval is the default interval between two SSE heartbeat comments.
const defaultSSEHeartbeatInterval = 30 * time.Second

// The default shares of the cap: one key may hold half of it, the callers without a key together a quarter, so that
// the two together never fill it and a third caller always finds a slot.
const (
	perKeyDivisor    = 2
	anonymousDivisor = 4
)

// defaultWriteTimeout bounds the write of one message to one websocket client: a client that does not take it in
// that time is closed and removed.
const defaultWriteTimeout = 10 * time.Second

type options struct {
	now func() time.Time
	// jitter is the source of the reconnect delays, a value in [0, 1); it must be safe for concurrent use.
	jitter func() float64
	log    *slog.Logger
	// limiter counts the resumed streams whose state could not be read; nil means nothing is counted.
	limiter *Limiter
	// websocketWriters is the size of the pool that writes the broadcasts to the websocket clients.
	websocketWriters int
	// maxStreams is the cap of open change streams; zero or less means none.
	maxStreams int
	// perKey and anonymous are the limits of one key and of the callers without a key; negative means "derive from
	// maxStreams" (the default), zero none.
	perKey               int
	anonymous            int
	sseHeartbeatInterval time.Duration
	writeTimeout         time.Duration
	// reconnectMin and reconnectMax are the window of the reconnect delay that a stream tells its client and that a
	// refusal tells with Retry-After; a zero reconnectMax sends no hint (a refusal then says one second).
	reconnectMin       time.Duration
	reconnectMax       time.Duration
	includeFlagDetails bool
}

// Option configures flag change streams.
type Option func(*options)

type flagChangeNames struct {
	Deleted map[string]struct{} `json:"deleted"`
	Added   map[string]struct{} `json:"added"`
	Updated map[string]struct{} `json:"updated"`
}

// WithLimiter makes the SSE service count in the limiter the resumed streams whose state could not be read, and both
// services the events that a client skipped because it had a newer state, so that [Limiter.Stats] and the streams
// metrics report them.
func WithLimiter(limiter *Limiter) Option {
	return func(o *options) {
		o.limiter = limiter
	}
}

// WithMaxStreams sets the cap of open change streams (SSE and websocket together) of the [Limiter]. A value <= 0 means
// no cap.
func WithMaxStreams(limit int) Option {
	return func(o *options) {
		o.maxStreams = max(limit, 0)
	}
}

// WithMaxStreamsPerKey sets the most change streams one API key may hold. Zero turns the limit off. Unset, it is half
// of the cap of [WithMaxStreams] (at least one), so that one key can not take every slot.
func WithMaxStreamsPerKey(limit int) Option {
	return func(o *options) {
		o.perKey = max(limit, 0)
	}
}

// WithMaxAnonymousStreams sets the most change streams that the callers without an API key (a public flag set) may hold
// together. Zero turns the limit off. Unset, it is a quarter of the cap of [WithMaxStreams] (at least one).
func WithMaxAnonymousStreams(limit int) Option {
	return func(o *options) {
		o.anonymous = max(limit, 0)
	}
}

// perKeyLimit is the limit of one key: the setting, or half of the cap.
func (o *options) perKeyLimit() int {
	if o.perKey >= 0 {
		return o.perKey
	}

	return derivedShare(o.maxStreams, perKeyDivisor)
}

// anonymousLimit is the limit of the callers without a key: the setting, or a quarter of the cap.
func (o *options) anonymousLimit() int {
	if o.anonymous >= 0 {
		return o.anonymous
	}

	return derivedShare(o.maxStreams, anonymousDivisor)
}

// derivedShare is the part of the cap that a caller gets by default; no cap, no share.
func derivedShare(maxStreams, divisor int) int {
	if maxStreams <= 0 {
		return 0
	}

	return max(maxStreams/divisor, 1)
}

// WithReconnectWindow sets the window of the reconnect delay: every SSE stream tells its client a delay within it (the
// retry field), and a refusal tells one in its Retry-After header. A max <= 0 turns the hint off; a min above max is
// taken as max.
func WithReconnectWindow(minDelay, maxDelay time.Duration) Option {
	return func(o *options) {
		o.reconnectMax = max(maxDelay, 0)
		o.reconnectMin = min(max(minDelay, 0), o.reconnectMax)
	}
}

// WithJitter sets the source of the reconnect delays: a function that returns a value in [0, 1), safe for concurrent
// use. The default is the random source of the operating system; a test gives a fixed one.
func WithJitter(source func() float64) Option {
	return func(o *options) {
		if source != nil {
			o.jitter = source
		}
	}
}

// WithLogger sets the logger of the [Limiter] and of the SSE service. Each of its two warn lines comes once a minute at
// most, whatever the number of events, and says how many events it stands for: the refusals of streams (the Limiter)
// and the resumed streams whose state could not be read (the SSE service; its line has no stream and no key).
func WithLogger(logger *slog.Logger) Option {
	return func(o *options) {
		if logger != nil {
			o.log = logger
		}
	}
}

// WithFlagDetails controls whether stream payloads include flag definitions (targeting rules, variations). Off by
// default: a payload then names the flags that changed, nothing more. The relay turns it on only with
// server.inProcessEvaluation, which already serves the definitions.
func WithFlagDetails(include bool) Option {
	return func(o *options) {
		o.includeFlagDetails = include
	}
}

// WithSSEHeartbeatInterval sets the interval between two SSE heartbeat comments,
// sent to keep idle connections open through proxies. A value <= 0 disables the heartbeat.
func WithSSEHeartbeatInterval(interval time.Duration) Option {
	return func(o *options) {
		o.sseHeartbeatInterval = interval
	}
}

// WithClock sets the clock that the write deadlines of an SSE stream and the pace of its warn line about resumed
// streams are computed from. The default is the real
// time: a network deadline is enforced by the runtime, so a stream that runs against the network keeps the default.
func WithClock(now func() time.Time) Option {
	return func(o *options) {
		if now != nil {
			o.now = now
		}
	}
}

// WithWriteTimeout sets the time a websocket client has to take a message before it is closed and removed (the write
// deadline of the connection), and the write deadline of every write of an SSE stream. A value <= 0 keeps the default.
func WithWriteTimeout(timeout time.Duration) Option {
	return func(o *options) {
		if timeout > 0 {
			o.writeTimeout = timeout
		}
	}
}

// WithWebsocketWriters sets the number of goroutines that write the broadcasts to the websocket clients; a value <= 0
// keeps [DefaultWebsocketWriters]. It bounds the writes in flight, not the clients.
func WithWebsocketWriters(count int) Option {
	return func(o *options) {
		if count > 0 {
			o.websocketWriters = count
		}
	}
}

func newOptions(opts ...Option) options {
	cfg := options{
		perKey:               -1,
		anonymous:            -1,
		sseHeartbeatInterval: defaultSSEHeartbeatInterval,
		writeTimeout:         defaultWriteTimeout,
		websocketWriters:     DefaultWebsocketWriters,
		//nolint:forbidigo // default real clock for network write deadlines; tests inject a clock
		now:    time.Now,
		jitter: jitter.Fraction,
		log:    nilguard.LoggerOrDiscard(nil),
	}
	for _, opt := range opts {
		opt(&cfg)
	}

	return cfg
}

func flagChangePayload(diff notifier.DiffCache, includeFlagDetails bool) any {
	if includeFlagDetails {
		return inProcessForms(diff)
	}

	return flagChangeNames{
		Deleted: mapKeys(diff.Deleted),
		Added:   mapKeys(diff.Added),
		Updated: mapKeys(diff.Updated),
	}
}

func mapKeys[T any](values map[string]T) map[string]struct{} {
	keys := make(map[string]struct{}, len(values))
	for key := range values {
		keys[key] = struct{}{}
	}

	return keys
}

// inProcessForms returns the diff with each side that has another form for an in-process provider (a flag that uses
// segments, see [flagdef.Flag.InProcessForm]) in that form, the configuration route's refused form. The diff it is
// given is not changed; a diff with no such side is returned as it is.
func inProcessForms(diff notifier.DiffCache) notifier.DiffCache {
	return notifier.DiffCache{
		Added:   formsOf(diff.Added),
		Deleted: formsOf(diff.Deleted),
		Updated: updatedFormsOf(diff.Updated),
	}
}

// formsOf is the flags with the forms for an in-process provider; the map it is given when none has one.
func formsOf(flags map[string]flagdef.Flag) map[string]flagdef.Flag {
	out, copied := flags, false

	for key, flag := range flags {
		shown, ok := inProcessForm(flag)
		if !ok {
			continue
		}

		if !copied {
			out, copied = maps.Clone(flags), true
		}

		out[key] = shown
	}

	return out
}

// updatedFormsOf is formsOf for the two sides of each update.
func updatedFormsOf(updates map[string]notifier.DiffUpdated) map[string]notifier.DiffUpdated {
	out, copied := updates, false

	for key, update := range updates {
		before, okBefore := inProcessForm(update.Before)
		after, okAfter := inProcessForm(update.After)

		if !okBefore && !okAfter {
			continue
		}

		if !copied {
			out, copied = maps.Clone(updates), true
		}

		if okBefore {
			update.Before = before
		}

		if okAfter {
			update.After = after
		}

		out[key] = update
	}

	return out
}

// inProcessForm is the form of a side for an in-process provider, false when the side is shown as it is.
func inProcessForm(flag flagdef.Flag) (*flagdef.InternalFlag, bool) {
	if flag == nil {
		return nil, false
	}

	return flag.InProcessForm()
}
