package eventaccel

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"sync"
	"sync/atomic"
	"time"

	"go.opentelemetry.io/otel/attribute"
	"go.opentelemetry.io/otel/codes"

	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/pkgs/ctxwait"
	"github.com/blackbirdworks/semaphore/pkgs/jitter"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/nilguard"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
	"github.com/blackbirdworks/semaphore/pkgs/poller"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
)

// ErrInvalidConfig is wrapped by the error of [New] for a configuration the accelerator can not run with.
var ErrInvalidConfig = errors.New("eventaccel: invalid configuration")

// The state of the accelerator, in [Status.State].
const (
	// StateStarting is the state before the first answer of the queue.
	StateStarting = "starting"
	// StateListening is the state while the queue answers.
	StateListening = "listening"
	// StateUnreachable is the state while the queue does not answer: the polling goes on as it is.
	StateUnreachable = "unreachable"
	// StateDegraded is the state while the queue answers but the messages that were read can not be deleted: they come
	// back after the visibility timeout, and the reader turns them down. The polling goes on as it is.
	StateDegraded = "degraded"
	// StateRestarting is the state while the accelerator waits to start again after a failure inside it (a panic): the
	// wait grows with the failures in a row, up to a minute. The polling goes on as it is.
	StateRestarting = "restarting"
	// StateStopped is the state after [Accelerator.Run] returned: the accelerator is stopping with the relay.
	StateStopped = "stopped"
)

// The results of a message, in [Status.Messages].
const (
	// ResultMatched is a message about a write of the watched object.
	ResultMatched = "matched"
	// ResultSkipped is a valid message that asks for nothing: another object or bucket, another kind of event, a test.
	ResultSkipped = "skipped"
	// ResultMalformed is a message that is not an S3 event notification.
	ResultMalformed = "malformed"
)

// The results of the request of a poll, in [Status.Polls].
const (
	// PollRequested is a poll that the reader was asked for.
	PollRequested = "requested"
	// PollUnneeded is a request that the reader turned down: it had read that object already, it was waiting after
	// failed polls, or it was not polling.
	PollUnneeded = "unneeded"
)

const (
	// DefaultMinInterval is the shortest time between two requests of a poll, and the window in which the
	// notifications of a burst are one.
	DefaultMinInterval = 10 * time.Second
	// MinMinInterval is the shortest interval of [Config.MinInterval].
	MinMinInterval = time.Second
	// MaxMinInterval is the longest interval of [Config.MinInterval].
	MaxMinInterval = time.Hour

	// maxBackoff bounds the wait after a failed receive.
	maxBackoff     = time.Minute
	initialBackoff = time.Second
	// backoffFloor is the part of a wait that the jitter never takes: a wait is between that part and the whole.
	backoffFloor = 0.5
	// backoffGrowth is how many times longer the next wait after a failed receive is.
	backoffGrowth = 2
)

// The span of a receive, and its attribute.
const (
	receiveOperation = "receive"
	attrMessages     = "semaphore.eventaccel.messages"
)

// Poller is the change source as the accelerator sees it: the one way to ask for a poll.
type Poller interface {
	// Nudge asks for a poll now. It answers false when the source is waiting after failed polls.
	Nudge() bool
}

// Message is one message of the queue.
type Message struct {
	// Body is the text of the message.
	Body string
	// Handle identifies the message for [Queue.Delete].
	Handle string
}

// Queue is the queue that the notifications arrive in.
type Queue interface {
	// Receive waits for messages (long polling) and returns them; it returns when ctx ends.
	Receive(ctx context.Context) ([]Message, error)
	// Delete removes the messages that were read, so that the queue does not deliver them again.
	Delete(ctx context.Context, messages []Message) error
}

// Config configures an [Accelerator].
type Config struct {
	// Tracing are the OpenTelemetry providers of the accelerator: with them enabled every turn of the loop (a receive,
	// the handling and the delete of what it brought, also an empty long poll) is a root span of its own
	// ("eventqueue receive"), the parent of the receive and of the delete request. The zero value records nothing.
	Tracing tracing.Providers
	// Queue delivers the notifications.
	Queue Queue
	// Poller is the change source.
	Poller Poller
	// Logger receives the logs; nil discards them.
	Logger *slog.Logger
	// Wait is the one timer of the accelerator: it blocks for d or until ctx ends, and returns the error of ctx then.
	// A test replaces it. nil is a timer.
	Wait func(ctx context.Context, d time.Duration) error
	// Jitter returns a value in [0, 1) that spreads the wait after a failed receive; nil is a source of the runtime.
	Jitter func() float64
	// Watches name the places to look at: a notification about an object that no watch holds is skipped.
	Watches []Watch
	// MinInterval is the window of a burst and the shortest time between two requests of a poll; zero is
	// [DefaultMinInterval].
	MinInterval time.Duration
}

// Status is what the accelerator reports: its state and counts. It holds no queue address, no key and no secret.
type Status struct {
	LastMessage time.Time `json:"lastMessage,omitzero"`
	// LastDeleteError is the time of the last failed delete of messages, zero for none.
	LastDeleteError time.Time         `json:"lastDeleteError,omitzero"`
	Messages        map[string]uint64 `json:"messages"`
	Polls           map[string]uint64 `json:"polls"`
	State           string            `json:"state"`
	ReceiveErrors   uint64            `json:"receiveErrors"`
	// Restarts is the number of times the accelerator started again after a failure inside it.
	Restarts uint64 `json:"restarts"`
	// DeleteErrors is the number of deletes of messages that failed.
	DeleteErrors uint64        `json:"deleteErrors"`
	MinInterval  time.Duration `json:"minInterval"`
}

// Accelerator turns the notifications of a queue into requests of a poll. Build it with [New], run it once with
// [Accelerator.Run]. It never changes how the reader polls: it asks, and the reader decides.
type Accelerator struct {
	state         atomic.Pointer[string]
	signal        chan struct{}
	cfg           Config
	carried       consumer
	messages      [3]atomic.Uint64
	polls         [2]atomic.Uint64
	receiveErrors atomic.Uint64
	window        int
	restarts      atomic.Uint64
	deleteErrors  atomic.Uint64
	lastMessage   atomic.Int64
	lastDelete    atomic.Int64
	mu            sync.Mutex
	progress      atomic.Bool
	started       atomic.Bool
}

// New builds an accelerator.
func New(cfg *Config) (*Accelerator, error) {
	own := *cfg

	switch {
	case own.Queue == nil:
		return nil, fmt.Errorf("%w: no queue", ErrInvalidConfig)
	case own.Poller == nil:
		return nil, fmt.Errorf("%w: no poller", ErrInvalidConfig)
	case len(own.Watches) == 0:
		return nil, fmt.Errorf("%w: nothing to watch", ErrInvalidConfig)
	case own.MinInterval != 0 && (own.MinInterval < MinMinInterval || own.MinInterval > MaxMinInterval):
		return nil, fmt.Errorf(
			"%w: the interval is not between %s and %s",
			ErrInvalidConfig,
			MinMinInterval,
			MaxMinInterval,
		)
	}

	if own.MinInterval == 0 {
		own.MinInterval = DefaultMinInterval
	}

	own.Logger = logctx.Component(nilguard.LoggerOrDiscard(own.Logger), tracing.ComponentEventQueue)

	if own.Wait == nil {
		own.Wait = ctxwait.Sleep
	}

	if own.Jitter == nil {
		own.Jitter = jitter.Fraction
	}

	acc := &Accelerator{cfg: own, signal: make(chan struct{}, 1)}
	acc.storeState(StateStarting)

	return acc, nil
}

// ErrAlreadyRunning is returned by a second call of [Accelerator.Run].
var ErrAlreadyRunning = errors.New("eventaccel: already running")

// Run reads the queue until ctx ends, and returns nil then; no goroutine outlives it. A queue that is down, a message
// that does not parse or a failure inside the accelerator never reach the reader: the accelerator logs, counts, and
// goes on. After a panic inside it the accelerator starts again after a pause (the state is [StateRestarting]) that
// grows with the panics in a row, up to a minute, and is short again once a batch of messages was handled and deleted.
// A notification that came while it was down is not lost for good: the next poll finds the change. It can be called
// once.
func (a *Accelerator) Run(ctx context.Context) error {
	if !a.started.CompareAndSwap(false, true) {
		return ErrAlreadyRunning
	}

	defer a.storeState(StateStopped)

	failures := 0

	for ctx.Err() == nil {
		a.progress.Store(false)

		if !a.runLoops(ctx) {
			return nil
		}

		if a.progress.Load() {
			failures = 0
		}

		failures++

		pause := a.backoff().Wait(failures)

		a.restarts.Add(1)
		a.storeState(StateRestarting)
		a.cfg.Logger.LogAttrs(
			ctx, slog.LevelWarn, "event accelerator: a loop failed, it starts again after a pause, polling goes on",
			slog.Int("failures", failures), slog.Duration("pause", pause),
		)

		if a.cfg.Wait(ctx, pause) != nil {
			return nil
		}

		a.storeState(StateStarting)
	}

	return nil
}

// Status returns the state and the counts. It never blocks.
func (a *Accelerator) Status() Status {
	state := a.loadState()

	status := Status{
		State: state, MinInterval: a.cfg.MinInterval, ReceiveErrors: a.receiveErrors.Load(),
		Restarts:     a.restarts.Load(),
		DeleteErrors: a.deleteErrors.Load(),
		Messages: map[string]uint64{
			ResultMatched: a.messages[outcomeMatched].Load(), ResultSkipped: a.messages[outcomeSkipped].Load(),
			ResultMalformed: a.messages[outcomeMalformed].Load(),
		},
		Polls: map[string]uint64{PollRequested: a.polls[0].Load(), PollUnneeded: a.polls[1].Load()},
	}

	if last := a.lastMessage.Load(); last != 0 {
		status.LastMessage = time.Unix(0, last).UTC()
	}

	if last := a.lastDelete.Load(); last != 0 {
		status.LastDeleteError = time.Unix(0, last).UTC()
	}

	return status
}

// runLoops runs the two loops until ctx ends or one of them panics, and tells whether a panic ended them.
func (a *Accelerator) runLoops(ctx context.Context) bool {
	var (
		requester sync.WaitGroup
		panicked  atomic.Bool
	)

	// one context for both loops: whichever ends first (a panic included) ends the other, so a consumer never goes
	// on receiving and deleting messages that nobody acts on
	loopCtx, stop := context.WithCancel(ctx)
	defer stop()

	requester.Go(func() {
		defer stop()

		if a.safely(loopCtx, "requester", a.request) {
			panicked.Store(true)
		}
	})

	if a.safely(loopCtx, "consumer", a.consume) {
		panicked.Store(true)
	}

	stop()
	requester.Wait()

	return panicked.Load() && ctx.Err() == nil
}

// safely runs a loop of the accelerator and keeps a panic inside it from reaching the process: the guard logs it with
// its type and stack (never its value). It tells whether the loop panicked.
func (a *Accelerator) safely(ctx context.Context, name string, loop func(context.Context)) bool {
	return panicguard.Call(logctx.With(ctx, a.cfg.Logger), "event accelerator "+name, func() { loop(ctx) }) != nil
}

// consume reads the queue: long polls, one message after the other, until ctx ends.
func (a *Accelerator) consume(ctx context.Context) {
	// the state of the deletes outlives a restart: the loops of a restart run one after the other (Run waits for both)
	state := &a.carried
	state.failures = 0

	for ctx.Err() == nil {
		if !a.receiveOnce(ctx, state) {
			return
		}
	}
}

// consumer is what the loop of [Accelerator.consume] keeps from one receive to the next.
type consumer struct {
	// failures is the number of failed receives in a row.
	failures int
	// deletesFailing is true from a failed delete until a delete works: a receive in between proves nothing about it.
	deletesFailing bool
}

// backoff is the wait after failed receives: it starts at a second, doubles up to a minute, and keeps half to all
// of it.
func (a *Accelerator) backoff() poller.Backoff {
	return poller.Backoff{
		Base: initialBackoff, Factor: backoffGrowth, Max: maxBackoff, Floor: backoffFloor, Rand: a.cfg.Jitter,
	}
}

// receiveOnce is one turn of the loop: a receive, then the handling and the delete of what it brought. It tells whether
// the loop goes on: false when ctx ended during the turn. The turn is a root span of its own, the parent of the receive
// request, of the handling and of the delete request, so that none of them is an orphan.
func (a *Accelerator) receiveOnce(ctx context.Context, state *consumer) bool {
	spanName, spanOpts := tracing.Background(tracing.ComponentEventQueue, receiveOperation)

	ctx, span := a.cfg.Tracing.Tracer().Start(ctx, spanName, spanOpts...)
	defer span.End()

	messages, err := a.cfg.Queue.Receive(ctx)
	if err != nil {
		if ctx.Err() != nil {
			return false
		}

		a.receiveErrors.Add(1)
		a.setState(ctx, StateUnreachable, err)

		// the span is the receive, not the wait that follows; the status has no text of the error (it can hold a URL)
		span.SetStatus(codes.Error, "receive failed")
		span.End()

		// a wait that grows to a minute, spread so that the replicas of a fleet do not come back together
		state.failures++

		return a.cfg.Wait(ctx, a.backoff().Wait(state.failures)) == nil
	}

	state.failures = 0

	// a queue whose deletes fail stays degraded until a delete works, whatever the receives in between did
	if state.deletesFailing {
		a.setState(ctx, StateDegraded, nil)
	} else {
		a.setState(ctx, StateListening, nil)
	}

	if len(messages) == 0 {
		return true
	}

	if span.IsRecording() {
		span.SetAttributes(attribute.Int(attrMessages, len(messages)))
	}

	for i := range messages {
		a.handle(&messages[i])
	}

	err = a.cfg.Queue.Delete(ctx, messages)

	switch {
	case err == nil:
		state.deletesFailing = false

		a.progress.Store(true)
		a.setState(ctx, StateListening, nil)
	case ctx.Err() == nil:
		state.deletesFailing = true

		span.SetStatus(codes.Error, "delete failed")

		// the queue delivers them again after its visibility timeout: the same notifications, which the
		// reader turns down when it has read the object. One line when the state changes, not one per batch.
		a.deleteErrors.Add(1)
		a.lastDelete.Store(clock.Now().UnixNano())
		a.setState(ctx, StateDegraded, err)
	}

	return true
}

// handle counts a message, and tells the requester about it when it names the watched object.
func (a *Accelerator) handle(message *Message) {
	result := classify(message.Body, a.cfg.Watches)
	a.messages[result].Add(1)

	if result != outcomeMatched {
		return
	}

	a.lastMessage.Store(clock.Now().UnixNano())

	// the signal and the state change together: the requester takes both under the same lock
	a.mu.Lock()
	defer a.mu.Unlock()

	a.window++

	select {
	case a.signal <- struct{}{}:
	default:
	}
}

// request turns the signals into requests of a poll: one for a burst, and never more than one per interval.
func (a *Accelerator) request(ctx context.Context) {
	for {
		select {
		case <-ctx.Done():
			return
		case <-a.signal:
		}

		// the window: what arrives meanwhile is part of this request
		if a.cfg.Wait(ctx, a.cfg.MinInterval) != nil {
			return
		}

		a.mu.Lock()
		a.window = 0

		// the notifications that came in the window are in this request: their signal is spent
		select {
		case <-a.signal:
		default:
		}

		a.mu.Unlock()

		if a.cfg.Poller.Nudge() {
			a.polls[0].Add(1)
		} else {
			a.polls[1].Add(1)
		}
	}
}

// storeState records the state without a log line.
func (a *Accelerator) storeState(state string) { a.state.Store(&state) }

// loadState returns the recorded state, empty before the first one.
func (a *Accelerator) loadState() string {
	if state := a.state.Load(); state != nil {
		return *state
	}

	return ""
}

// setState records the state and logs a change, once, not once per failed receive.
func (a *Accelerator) setState(ctx context.Context, state string, cause error) {
	// a stopped accelerator stays stopped: the loop that goes on after the other one failed does not revive it
	for {
		previous := a.state.Load()
		if previous != nil && (*previous == state || *previous == StateStopped) {
			return
		}

		if a.state.CompareAndSwap(previous, &state) {
			break
		}
	}

	attrs := []slog.Attr{slog.String("state", state)}
	level := slog.LevelInfo

	if cause != nil {
		level = slog.LevelWarn

		attrs = append(attrs, slogkit.Err(cause))
	}

	a.cfg.Logger.LogAttrs(ctx, level, "event accelerator: the queue changed state, polling goes on as it is", attrs...)
}
