package flagdata_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagdata"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
)

const (
	connSrc   = "src"
	setNoName = "apiKeys: [key-a]\nflags:\n  - {key: flags/a.yaml}\n"
)

func flagFile(value int) string {
	return fmt.Sprintf("f:\n  variations: {v: %d}\n  defaultRule: {variation: v}\n", value)
}

func ref(key string) flagsource.Ref { return flagsource.Ref{Connection: connSrc, Key: key} }

// setEvent is the event of a flag set file that names the given flag files (key to content).
func setEvent(key, body string, files map[string]string) flagsource.Event {
	sum := sha256.New()
	_, _ = sum.Write([]byte(body))

	for _, content := range files {
		_, _ = sum.Write([]byte(content))
	}

	event := flagsource.Event{
		Kind: flagsource.KindSet, Set: ref(key), Marker: hex.EncodeToString(sum.Sum(nil)), Bytes: []byte(body),
	}

	// the order of the files decides which definition wins: the same files are always sent in the same order
	for _, fkey := range slices.Sorted(maps.Keys(files)) {
		content := files[fkey]
		event.Files = append(event.Files, flagsource.File{
			Ref: ref(fkey), Kind: flagsource.FileFlags, Marker: strconv.Itoa(len(content)), Bytes: []byte(content),
		})
	}

	return event
}

func unreadable(detail string) flagsource.Event {
	return flagsource.Event{
		Kind: flagsource.KindUnreadable, Set: ref(setOne), Reason: flagsource.ReasonNotFound, Detail: detail,
	}
}

func gone(key string) flagsource.Event {
	return flagsource.Event{Kind: flagsource.KindGone, Set: ref(key)}
}

func pass(keys ...string) flagsource.Event {
	event := flagsource.Event{Kind: flagsource.KindPass}
	for _, key := range keys {
		event.Present = append(event.Present, ref(key))
	}

	return event
}

// recorder is the applier of a test: it keeps the content of every generation.
type recorder struct {
	contents []*flagruntime.Content
	mu       sync.Mutex
}

func (r *recorder) Submit(content *flagruntime.Content) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.contents = append(r.contents, content)
}

func (r *recorder) all() []*flagruntime.Content {
	r.mu.Lock()
	defer r.mu.Unlock()

	return append([]*flagruntime.Content(nil), r.contents...)
}

// fakeClock is a clock a test moves, so nothing sleeps.
type fakeClock struct{ now atomic.Int64 }

func newFakeClock() *fakeClock {
	clk := &fakeClock{}
	clk.now.Store(time.Date(2025, 6, 15, 12, 0, 0, 0, time.UTC).UnixNano())

	return clk
}

func (c *fakeClock) Now() time.Time { return time.Unix(0, c.now.Load()).UTC() }

func (c *fakeClock) Advance(d time.Duration) { c.now.Add(int64(d)) }

// rig is a consumer on a recorder and a fake clock.
type rig struct {
	cons *flagdata.Consumer
	rec  *recorder
	clk  *fakeClock
	// startFailed counts the calls of OnStartFailed, and startErr holds the last error it got.
	startFailed atomic.Int32
	startErr    atomic.Pointer[error]
}

func newRig(t *testing.T) *rig {
	t.Helper()

	rec := &recorder{}
	clk := newFakeClock()

	return &rig{
		cons: flagdata.New(&flagdata.Config{Applier: rec, Now: clk.Now}), rec: rec, clk: clk,
	}
}

// feed hands the events to the consumer, one after the other.
func (r *rig) feed(events ...flagsource.Event) {
	for i := range events {
		r.cons.Handle(context.Background(), &events[i])
	}
}

// invalid is the problem of a flag set file, by its connection and key.
func invalid(t *testing.T, status *flagdata.Status, key string) flagdata.Problem {
	t.Helper()

	for _, p := range status.Invalid {
		if p.File == connSrc+"/"+key {
			return p
		}
	}

	require.Failf(t, "not invalid", "%s is not in %v", key, status.Invalid)

	return flagdata.Problem{}
}
