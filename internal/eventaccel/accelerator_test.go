package eventaccel_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"log/slog"
	"os"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/eventaccel"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/leakwait"
)

// TestMain pins the clock. It then fails the run when a goroutine of the package is still running after the tests: an
// accelerator ends the loops it starts before Run returns (the product frames are named eventaccel.(...), the test
// frames eventaccel_test.(...)).
func TestMain(m *testing.M) {
	clocktest.Freeze()

	code := m.Run()

	os.Exit(leakwait.Finish(os.Stderr, leakwait.Bound, code, "code of the eventaccel package",
		leakwait.Contains("/internal/eventaccel.")))
}

const (
	bucket  = "flags"
	key     = "flagsets/stable.yaml"
	etagABC = "abc"
)

// messageCounts is the count of the messages of a run, by result.
func messageCounts(matched, skipped, malformed uint64) map[string]uint64 {
	return map[string]uint64{
		eventaccel.ResultMatched: matched, eventaccel.ResultSkipped: skipped, eventaccel.ResultMalformed: malformed,
	}
}

// pollCounts is the count of the requests of a poll of a run, by result.
func pollCounts(requested, unneeded uint64) map[string]uint64 {
	return map[string]uint64{eventaccel.PollRequested: requested, eventaccel.PollUnneeded: unneeded}
}

var errQueueDown = errors.New("the queue is down")

// s3Event is the notification S3 writes for an object, with the ETag of the object.
func s3Event(name, objectKey, etag string) string {
	return `{"Records":[{"eventSource":"aws:s3","eventName":"` + name + `","s3":{"bucket":{"name":"` + bucket +
		`"},"object":{"key":"` + objectKey + `","eTag":"` + etag + `"}}}]}`
}

// snsWrap is the envelope that SNS puts around a message in a queue.
func snsWrap(message string) string {
	return `{"Type":"Notification","MessageId":"m","Message":` + quote(message) + `}`
}

func quote(text string) string {
	return `"` + strings.NewReplacer(`\`, `\\`, `"`, `\"`).Replace(text) + `"`
}

// step is one answer of the scripted queue: messages, or an error.
type step struct {
	err      error
	messages []string
}

// scriptedQueue answers its steps in order, then blocks until the context ends. drained is closed once the last step
// was answered and its messages deleted.
type scriptedQueue struct {
	deleteErr error
	drained   chan struct{}
	begun     chan struct{}
	steps     []step
	// deleteFails is how many deletes fail: zero for all of them when deleteErr is set.
	deleteFails int64
	failed      atomic.Int64
	deleted     atomic.Int64
	next        int
	begin       sync.Once
	mu          sync.Mutex
}

func (q *scriptedQueue) Receive(ctx context.Context) ([]eventaccel.Message, error) {
	q.begin.Do(func() { close(q.begun) })

	q.mu.Lock()

	if q.next >= len(q.steps) {
		q.mu.Unlock()
		<-ctx.Done()

		return nil, fmt.Errorf("context: %w", ctx.Err())
	}

	current := q.steps[q.next]
	q.next++
	last := q.next == len(q.steps)
	q.mu.Unlock()

	if current.err != nil {
		if last {
			defer close(q.drained)
		}

		return nil, current.err
	}

	if last && len(current.messages) == 0 {
		defer close(q.drained)
	}

	out := make([]eventaccel.Message, 0, len(current.messages))
	for _, body := range current.messages {
		out = append(out, eventaccel.Message{Body: body, Handle: "h"})
	}

	return out, nil
}

func (q *scriptedQueue) Delete(_ context.Context, messages []eventaccel.Message) error {
	q.deleted.Add(int64(len(messages)))

	q.mu.Lock()
	finished := q.next == len(q.steps)
	q.mu.Unlock()

	if finished {
		close(q.drained)
	}

	if q.deleteErr != nil && (q.deleteFails == 0 || q.failed.Add(1) <= q.deleteFails) {
		return q.deleteErr
	}

	return nil
}

// recordingPoller records the nudges, and answers them.
type recordingPoller struct {
	got    chan string
	panics bool
	answer bool
}

func (p *recordingPoller) Nudge() bool {
	etag := ""

	if p.panics {
		panic("the poller failed")
	}

	p.got <- etag

	return p.answer
}

// runCase is one run of the accelerator on a scripted queue.
type runCase struct {
	deleteErr    error
	wantPolls    map[string]uint64
	wantMessages map[string]uint64
	name         string
	wantMidState string
	wantState    string
	wantNudges   []string
	steps        []step
	// deleteFails limits the failed deletes to the first ones, zero for all.
	deleteFails int64
	// wantDeleteErrors is the count of failed deletes; wantDegradedLogs the lines about the degraded state.
	wantDeleteErrors uint64
	wantDegradedLogs int
	wantErrors       uint64
	wantBackoffs     int
	runTwice         bool
	pollerPanics     bool
	pollerAnswer     bool
}

// runCases are the runs of TestAccelerator_Run.
func runCases() []runCase {
	return []runCase{
		{
			name:  "a write of the watched object asks for one poll with its ETag",
			steps: []step{{messages: []string{s3Event("ObjectCreated:Put", key, etagABC)}}}, pollerAnswer: true,
			wantNudges: []string{""}, wantState: eventaccel.StateStopped, wantMidState: eventaccel.StateListening,
			wantMessages: messageCounts(1, 0, 0),
			wantPolls:    pollCounts(1, 0),
		},
		{
			name: "a burst of notifications of one ETag in the window is one poll",
			steps: []step{{messages: []string{
				s3Event("ObjectCreated:Put", key, etagABC), s3Event("ObjectCreated:Put", key, etagABC),
				s3Event("ObjectCreated:Post", key, etagABC), s3Event("ObjectCreated:Put", key, etagABC),
			}}, {messages: []string{s3Event("ObjectCreated:Put", key, etagABC)}}}, pollerAnswer: true,
			wantNudges: []string{""}, wantState: eventaccel.StateStopped, wantMidState: eventaccel.StateListening,
			wantMessages: messageCounts(5, 0, 0),
			wantPolls:    pollCounts(1, 0),
		},
		{
			name: "a burst that names several versions is one poll that names none",
			steps: []step{{messages: []string{
				s3Event("ObjectCreated:Put", key, etagABC), s3Event("ObjectCreated:Put", key, "def"),
			}}}, pollerAnswer: true,
			wantNudges: []string{""}, wantState: eventaccel.StateStopped, wantMidState: eventaccel.StateListening,
			wantMessages: messageCounts(2, 0, 0),
			wantPolls:    pollCounts(1, 0),
		},
		{
			name:  "a notification that names no ETag still asks for a poll",
			steps: []step{{messages: []string{s3Event("ObjectCreated:Put", key, "")}}}, pollerAnswer: true,
			wantNudges: []string{""}, wantState: eventaccel.StateStopped, wantMidState: eventaccel.StateListening,
			wantMessages: messageCounts(1, 0, 0),
			wantPolls:    pollCounts(1, 0),
		},
		{
			name: "an SNS envelope around the notification is read",
			steps: []step{
				{messages: []string{snsWrap(s3Event("ObjectCreated:Put", key, etagABC))}},
			},
			pollerAnswer: true,
			wantNudges:   []string{""},
			wantState:    eventaccel.StateStopped,
			wantMidState: eventaccel.StateListening,
			wantMessages: messageCounts(1, 0, 0),
			wantPolls:    pollCounts(1, 0),
		},
		{
			name: "an event name with the s3 prefix is read",
			steps: []step{
				{messages: []string{s3Event("s3:ObjectCreated:CompleteMultipartUpload", key, etagABC)}},
			},
			pollerAnswer: true,
			wantNudges:   []string{""},
			wantState:    eventaccel.StateStopped,
			wantMidState: eventaccel.StateListening,
			wantMessages: messageCounts(1, 0, 0),
			wantPolls:    pollCounts(1, 0),
		},
		{
			name: "the URL encoded key of the event is decoded",
			steps: []step{{messages: []string{
				s3Event("ObjectCreated:Put", "flagsets%2Fstable.yaml", etagABC),
			}}}, pollerAnswer: true,
			wantNudges: []string{""}, wantState: eventaccel.StateStopped, wantMidState: eventaccel.StateListening,
			wantMessages: messageCounts(1, 0, 0),
			wantPolls:    pollCounts(1, 0),
		},
		{
			name:  "a reader that has read the object already turns the request down",
			steps: []step{{messages: []string{s3Event("ObjectCreated:Put", key, etagABC)}}}, pollerAnswer: false,
			wantNudges: []string{""}, wantState: eventaccel.StateStopped, wantMidState: eventaccel.StateListening,
			wantMessages: messageCounts(1, 0, 0),
			wantPolls:    pollCounts(0, 1),
		},
		{
			name: "another key, another bucket, a delete, a test event and no record are skipped: no poll",
			steps: []step{{messages: []string{
				s3Event("ObjectCreated:Put", "flagsets/other.yaml", etagABC),
				strings.Replace(s3Event("ObjectCreated:Put", key, etagABC), `"name":"`+bucket, `"name":"other`, 1),
				s3Event("ObjectRemoved:Delete", key, etagABC),
				`{"Service":"Amazon S3","Event":"s3:TestEvent","Bucket":"` + bucket + `"}`,
				`{"Records":[]}`,
				snsWrap(`{"Service":"Amazon S3","Event":"s3:TestEvent"}`),
			}}}, pollerAnswer: true,
			wantState: eventaccel.StateStopped, wantMidState: eventaccel.StateListening,
			wantMessages: messageCounts(0, 6, 0),
			wantPolls:    pollCounts(0, 0),
		},
		{
			name: "a message that is not a notification is counted malformed: no poll",
			steps: []step{{messages: []string{
				"not json",
				`{}`,
				`[]`,
				`{"Records":"x"}`,
				snsWrap("not json"),
				snsWrap(snsWrap(s3Event("ObjectCreated:Put", key, "a"))),
				strings.Repeat("a", 300<<10),
			}}}, pollerAnswer: true,
			wantState: eventaccel.StateStopped, wantMidState: eventaccel.StateListening,
			wantMessages: messageCounts(0, 0, 7),
			wantPolls:    pollCounts(0, 0),
		},
		{
			name:         "a queue that is down is counted, waited for with a growing wait, and polling is not asked",
			steps:        []step{{err: errQueueDown}, {err: errQueueDown}, {err: errQueueDown}},
			pollerAnswer: true,
			wantState:    eventaccel.StateStopped,
			wantMidState: eventaccel.StateUnreachable,
			wantErrors:   3,
			wantBackoffs: 3,
			wantMessages: messageCounts(0, 0, 0),
			wantPolls:    pollCounts(0, 0),
		},
		{
			name:         "a queue that comes back is read again",
			steps:        []step{{err: errQueueDown}, {messages: []string{s3Event("ObjectCreated:Put", key, etagABC)}}},
			pollerAnswer: true,
			wantNudges:   []string{""},
			wantState:    eventaccel.StateStopped,
			wantMidState: eventaccel.StateListening,
			wantErrors:   1,
			wantBackoffs: 1,
			wantMessages: messageCounts(1, 0, 0),
			wantPolls:    pollCounts(1, 0),
		},
		{
			name:         "a delete that fails is counted and the state is degraded, the poll is asked as before",
			steps:        []step{{messages: []string{s3Event("ObjectCreated:Put", key, etagABC)}}},
			deleteErr:    errQueueDown,
			pollerAnswer: true,
			wantNudges:   []string{""},
			wantState:    eventaccel.StateStopped,
			wantMidState: eventaccel.StateDegraded,
			wantMessages: messageCounts(1, 0, 0),
			wantPolls:    pollCounts(1, 0),

			wantDeleteErrors: 1, wantDegradedLogs: 1,
		},
		{
			name: "deletes that keep failing are all counted and the state change is logged once",
			steps: []step{
				{messages: []string{s3Event("ObjectCreated:Put", "flagsets/other.yaml", etagABC)}},
				{messages: []string{s3Event("ObjectCreated:Put", "flagsets/other.yaml", etagABC)}},
				{messages: []string{s3Event("ObjectCreated:Put", "flagsets/other.yaml", etagABC)}},
			},
			deleteErr: errQueueDown, pollerAnswer: true, wantState: eventaccel.StateStopped,
			wantMidState: eventaccel.StateDegraded, wantMessages: messageCounts(0, 3, 0), wantPolls: pollCounts(0, 0),
			wantDeleteErrors: 3, wantDegradedLogs: 1,
		},
		{
			name: "a delete that works again ends the degraded state",
			steps: []step{
				{messages: []string{s3Event("ObjectCreated:Put", "flagsets/other.yaml", etagABC)}},
				{messages: []string{s3Event("ObjectCreated:Put", "flagsets/other.yaml", etagABC)}},
			},
			deleteErr: errQueueDown, deleteFails: 1, pollerAnswer: true, wantState: eventaccel.StateStopped,
			wantMidState: eventaccel.StateListening, wantMessages: messageCounts(0, 2, 0), wantPolls: pollCounts(0, 0),
			wantDeleteErrors: 1, wantDegradedLogs: 1,
		},
		{
			name: "a receive that works after a failed receive does not end the degraded state: no delete worked yet",
			steps: []step{
				{messages: []string{s3Event("ObjectCreated:Put", "flagsets/other.yaml", etagABC)}},
				{err: errQueueDown},
				{},
			},
			deleteErr: errQueueDown, pollerAnswer: true, wantState: eventaccel.StateStopped,
			wantMidState: eventaccel.StateDegraded, wantMessages: messageCounts(0, 1, 0), wantPolls: pollCounts(0, 0),
			wantDeleteErrors: 1, wantDegradedLogs: 2, wantErrors: 1, wantBackoffs: 1,
		},
		{
			name:  "a poller that panics stops the accelerator and nothing else",
			steps: []step{{messages: []string{s3Event("ObjectCreated:Put", key, etagABC)}}}, pollerPanics: true,
			wantState: eventaccel.StateStopped, wantMidState: eventaccel.StateStopped,
			wantMessages: messageCounts(1, 0, 0),
			wantPolls:    pollCounts(0, 0),
		},
		{
			name: "a second run is refused", runTwice: true, wantState: eventaccel.StateStopped,
			wantMidState: eventaccel.StateStarting,
			wantMessages: messageCounts(0, 0, 0),
			wantPolls:    pollCounts(0, 0),
		},
	}
}

// newScriptedQueue is the queue that plays the script of the case.
func newScriptedQueue(tt *runCase) *scriptedQueue {
	queue := &scriptedQueue{
		steps:       tt.steps,
		deleteErr:   tt.deleteErr,
		deleteFails: tt.deleteFails,
		drained:     make(chan struct{}),
		begun:       make(chan struct{}),
	}
	if len(tt.steps) == 0 {
		close(queue.drained)
	}

	return queue
}

// windowWait is the wait of the accelerator: the burst window of 10 seconds ends when the test says so, any other
// wait is a backoff, counted, that ends at once.
func windowWait(window <-chan struct{}, backoffs *atomic.Int64) func(context.Context, time.Duration) error {
	return func(ctx context.Context, d time.Duration) error {
		if d != 10*time.Second {
			backoffs.Add(1)

			return nil
		}

		select {
		case <-window:
			return nil
		case <-ctx.Done():
			return ctx.Err()
		}
	}
}

func TestAccelerator_Run(t *testing.T) {
	t.Parallel()

	for _, tt := range runCases() {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			queue := newScriptedQueue(&tt)
			poller := &recordingPoller{answer: tt.pollerAnswer, panics: tt.pollerPanics, got: make(chan string, 16)}
			window := make(chan struct{})

			var backoffs atomic.Int64

			wait := windowWait(window, &backoffs)

			var logs lockedBuffer

			acc, err := eventaccel.New(&eventaccel.Config{
				Queue:   queue,
				Poller:  poller,
				Logger:  slog.New(slog.NewJSONHandler(&logs, nil)),
				Watches: []eventaccel.Watch{{Bucket: bucket, Prefix: key}},
				Wait:    wait,
				Jitter:  func() float64 { return 0.5 },
			})
			require.NoError(t, err)

			ctx, cancel := context.WithCancel(t.Context())
			done := make(chan error, 1)

			go func() { done <- acc.Run(ctx) }()

			if tt.runTwice {
				<-queue.begun

				require.ErrorIs(t, acc.Run(ctx), eventaccel.ErrAlreadyRunning)
			}

			<-queue.drained

			// one window per burst: the messages of the script are all read before it ends
			for range tt.wantNudges {
				window <- struct{}{}

				assert.Equal(t, tt.wantNudges[0], <-poller.got)
			}

			finished := false

			if tt.pollerPanics {
				window <- struct{}{}

				// the requester failed: Run ends by itself, the consumer does not go on without it
				require.NoError(t, <-done)

				finished = true
			}

			assert.Eventually(t, func() bool {
				status := acc.Status()

				return status.State == tt.wantMidState && backoffs.Load() >= int64(tt.wantBackoffs) &&
					status.DeleteErrors == tt.wantDeleteErrors
			}, 5*time.Second, time.Millisecond)

			cancel()

			if !finished {
				require.NoError(t, <-done)
			}

			status := acc.Status()
			assert.Equal(t, tt.wantState, status.State)
			assert.Equal(t, tt.wantMessages, status.Messages)
			assert.Equal(t, tt.wantErrors, status.ReceiveErrors)
			assert.Equal(t, tt.wantDeleteErrors, status.DeleteErrors)
			assert.Equal(t, tt.wantDeleteErrors == 0, status.LastDeleteError.IsZero())
			assert.Equal(t, tt.wantDegradedLogs, strings.Count(logs.String(), `"state":"degraded"`))
			assert.Equal(t, int64(tt.wantBackoffs), backoffs.Load())

			if !tt.pollerPanics {
				assert.Equal(t, tt.wantPolls, status.Polls)
			}

			// a panic is an error record with the type and the stack, never the value of the panic
			assert.Equal(t, tt.pollerPanics, strings.Contains(logs.String(), `"panicType":"string"`))
			assert.NotContains(t, logs.String(), "the poller failed")

			assert.Equal(t, 10*time.Second, status.MinInterval)
			assert.Equal(t, tt.wantMessages[eventaccel.ResultMatched] == 0, status.LastMessage.IsZero())
			assert.Empty(t, poller.got, "no other request of a poll")
		})
	}
}

func TestNew(t *testing.T) {
	t.Parallel()

	queue := &scriptedQueue{drained: make(chan struct{}), begun: make(chan struct{})}
	poller := &recordingPoller{got: make(chan string, 1)}

	tests := []struct {
		name        string
		wantErr     string
		cfg         eventaccel.Config
		wantMinimum time.Duration
	}{
		{
			name: "defaults",
			cfg: eventaccel.Config{
				Queue:   queue,
				Poller:  poller,
				Watches: []eventaccel.Watch{{Bucket: bucket, Prefix: key}},
			},
			wantMinimum: eventaccel.DefaultMinInterval,
		},
		{
			name: "an interval", cfg: eventaccel.Config{
				Queue:       queue,
				Poller:      poller,
				Watches:     []eventaccel.Watch{{Bucket: bucket, Prefix: key}},
				MinInterval: 3 * time.Second,
			}, wantMinimum: 3 * time.Second,
		},
		{
			name:    "no queue",
			cfg:     eventaccel.Config{Poller: poller, Watches: []eventaccel.Watch{{Bucket: bucket, Prefix: key}}},
			wantErr: "no queue",
		},
		{
			name:    "no poller",
			cfg:     eventaccel.Config{Queue: queue, Watches: []eventaccel.Watch{{Bucket: bucket, Prefix: key}}},
			wantErr: "no poller",
		},
		{
			name:    "nothing to watch",
			cfg:     eventaccel.Config{Queue: queue, Poller: poller},
			wantErr: "nothing to watch",
		},
		{
			name:    "an interval below one second",
			wantErr: "the interval is not between",
			cfg: eventaccel.Config{
				Queue:       queue,
				Poller:      poller,
				Watches:     []eventaccel.Watch{{Bucket: bucket, Prefix: key}},
				MinInterval: time.Millisecond,
			},
		},
		{
			name:    "an interval above one hour",
			wantErr: "the interval is not between",
			cfg: eventaccel.Config{
				Queue:       queue,
				Poller:      poller,
				Watches:     []eventaccel.Watch{{Bucket: bucket, Prefix: key}},
				MinInterval: 2 * time.Hour,
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			acc, err := eventaccel.New(&tt.cfg)
			if tt.wantErr != "" {
				require.ErrorIs(t, err, eventaccel.ErrInvalidConfig)
				require.ErrorContains(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.wantMinimum, acc.Status().MinInterval)
			assert.Equal(t, eventaccel.StateStarting, acc.Status().State)
		})
	}
}

// lockedBuffer is a log destination that the accelerator and the test use from two goroutines.
type lockedBuffer struct {
	buf bytes.Buffer
	mu  sync.Mutex
}

func (b *lockedBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	got, err := b.buf.Write(p)
	if err != nil {
		return got, fmt.Errorf("write: %w", err)
	}

	return got, nil
}

func (b *lockedBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.String()
}
