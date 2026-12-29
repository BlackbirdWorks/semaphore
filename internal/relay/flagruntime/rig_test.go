package flagruntime_test

import (
	"bytes"
	"context"
	"fmt"
	"log/slog"
	"runtime/pprof"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"gopkg.in/yaml.v3"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
)

// waitBound bounds every wait of a test on the engine. It only triggers when the engine does not answer, that is
// when a test fails; the tests never depend on it to pass.
const waitBound = 30 * time.Second

// objectBogus is a state the engine does not know: content that carries it is rejected.
const objectBogus flagruntime.ObjectState = "bogus"

// rig runs an engine. Every round ends with a result on rounds, and every change handed to the consumer ends
// with a signal on emitted, so a test waits for the engine's own signals, bounded by waitBound and by the end of
// the engine goroutine.
type rig struct {
	t       testing.TB
	holder  *flagruntime.Holder
	eng     *flagruntime.Engine
	rounds  chan flagruntime.RoundResult
	emitted chan flagruntime.Change
	done    chan struct{}
	cancel  context.CancelFunc
	label   string
	// parsed is appended by the engine goroutine; a test reads it after receiving a round result.
	parsed []flagruntime.ParseEvent
	once   sync.Once
}

func newRig(tb testing.TB, hooks flagruntime.Hooks, opts ...flagruntime.Option) *rig {
	tb.Helper()

	return newRigLogger(tb, nil, hooks, opts...)
}

func newRigLogger(tb testing.TB, logger *slog.Logger, hooks flagruntime.Hooks, opts ...flagruntime.Option) *rig {
	tb.Helper()

	harness := &rig{
		t:       tb,
		holder:  flagruntime.NewHolder(),
		rounds:  make(chan flagruntime.RoundResult, 1024),
		emitted: make(chan flagruntime.Change, 1024),
		done:    make(chan struct{}),
		label:   fmt.Sprintf("%s-%p", tb.Name(), tb),
	}

	user := hooks
	hooks.OnParse = func(event flagruntime.ParseEvent) {
		harness.parsed = append(harness.parsed, event)

		if user.OnParse != nil {
			user.OnParse(event)
		}
	}
	hooks.AfterRound = func(res flagruntime.RoundResult) {
		if user.AfterRound != nil {
			user.AfterRound(res)
		}

		harness.rounds <- res
	}
	hooks.OnEmit = func(change flagruntime.Change) {
		harness.emitted <- change

		if user.OnEmit != nil {
			user.OnEmit(change)
		}
	}

	harness.eng = flagruntime.NewEngine(
		logger,
		newService(tb),
		harness.holder,
		append([]flagruntime.Option{flagruntime.WithHooks(hooks)}, opts...)...)

	tb.Cleanup(harness.stop)

	return harness
}

func (r *rig) start() {
	ctx, cancel := context.WithCancel(context.Background())
	r.cancel = cancel

	go func() {
		defer close(r.done)

		// the label is inherited by every goroutine that Run would start: a leak shows up under it
		pprof.Do(ctx, pprof.Labels("engine", r.label), func(ctx context.Context) { r.eng.Run(ctx) })
	}()
}

// labelledGoroutines counts the goroutines (not the groups of the profile) of the process that carry the label
// of this rig's engine: a group line starts with the number of goroutines of the group.
func (r *rig) labelledGoroutines() int {
	var buf bytes.Buffer

	//nolint:errcheck // in-memory buffer write never fails
	_ = pprof.Lookup("goroutine").WriteTo(&buf, 1)

	count, group := 0, 0

	for line := range strings.SplitSeq(buf.String(), "\n") {
		if size, _, found := strings.Cut(line, " @ "); found {
			//nolint:errcheck // test helper parses controlled fixture input
			group, _ = strconv.Atoi(size)

			continue
		}

		if strings.HasPrefix(line, "# labels:") && strings.Contains(line, `"engine":"`+r.label+`"`) {
			count += group
		}
	}

	return count
}

func (r *rig) stop() {
	r.once.Do(func() {
		if r.cancel == nil {
			return
		}

		r.cancel()

		expired, stop := bound()
		defer stop()

		select {
		case <-r.done:
		case <-expired:
			assert.Fail(r.t, "the engine did not stop after its context was cancelled")
		}
	})
}

// bound returns the channel of a timer of waitBound and the function that stops it.
func bound() (<-chan time.Time, func() bool) {
	timer := time.NewTimer(waitBound)

	return timer.C, timer.Stop
}

// nextRound waits for the result of the next round.
func (r *rig) nextRound() flagruntime.RoundResult {
	r.t.Helper()

	expired, stop := bound()
	defer stop()

	select {
	case res := <-r.rounds:
		return res
	case <-r.done:
		// a round that ended before the engine stopped has its result buffered
		select {
		case res := <-r.rounds:
			return res
		default:
		}

		require.FailNow(r.t, "the engine stopped before the round ended")
	case <-expired:
		require.FailNow(r.t, "no round ended: the engine does not answer")
	}

	return flagruntime.RoundResult{}
}

// nextChange waits for the next change the consumer reads from the channel of the engine.
func (r *rig) nextChange() flagruntime.Change {
	r.t.Helper()

	expired, stop := bound()
	defer stop()

	select {
	case change, open := <-r.eng.Changes():
		require.True(r.t, open, "the change channel is closed")

		return change
	case <-r.done:
		require.FailNow(r.t, "the engine stopped before a change arrived")
	case <-expired:
		require.FailNow(r.t, "no change arrived: the engine does not answer")
	}

	return flagruntime.Change{}
}

// nextEmitted waits until the engine has handed one more change to the channel (without reading it).
func (r *rig) nextEmitted() {
	r.t.Helper()

	expired, stop := bound()
	defer stop()

	select {
	case <-r.emitted:
	case <-r.done:
		require.FailNow(r.t, "the engine stopped before it emitted a change")
	case <-expired:
		require.FailNow(r.t, "no change was emitted: the engine does not answer")
	}
}

// feed hands a content to the engine and waits for the round to end.
func (r *rig) feed(content *flagruntime.Content) flagruntime.RoundResult {
	r.t.Helper()

	r.eng.Submit(content)

	return r.nextRound()
}

// reload hands a bootstrap configuration to the engine and waits for the round to end.
func (r *rig) reload(cfg *bootstrap.Config) flagruntime.RoundResult {
	r.t.Helper()

	r.eng.Reload(cfg)

	return r.nextRound()
}

// parsedBootstrap reads a bootstrap file as the relay does: decoded strictly, with the defaults, validated.
func parsedBootstrap(t *testing.T, text string) *bootstrap.Config {
	t.Helper()

	cfg, err := bootstrap.Parse([]byte(text), nil, bootstrap.LoadOptions{})
	require.NoError(t, err)

	return cfg
}

func bootstrapFromYAML(t *testing.T, text string) *bootstrap.Config {
	t.Helper()

	var cfg bootstrap.Config

	require.NoError(t, yaml.Unmarshal([]byte(text), &cfg))

	return &cfg
}
