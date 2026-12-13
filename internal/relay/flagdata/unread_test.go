package flagdata_test

import (
	"context"
	"log/slog"
	"strings"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagdata"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
)

const (
	unreadBound = time.Minute
	textDenied  = "the store refuses the object"
	setSecond   = "apiKeys: [key-b]\nflags:\n  - {key: flags/b.yaml}\n"
)

// srcPlace is the place of the flag set files of the tests of this file.
func srcPlace() flagsource.Scope { return flagsource.Scope{Connection: connSrc, Prefix: dirSets} }

// innerPlace is a place whose prefix lies below srcPlace: the bootstrap accepts both as sources.
func innerPlace() flagsource.Scope {
	return flagsource.Scope{Connection: connSrc, Prefix: dirSets + "team/"}
}

func keyPlace(key string) flagsource.Scope { return flagsource.Scope{Connection: connSrc, Key: key} }

// endOfPass is the end of a pass that could not list the failed places and has not ended the first look of the waiting
// ones (a place that waits is in Incomplete too).
func endOfPass(present []string, failed, waiting []flagsource.Scope) flagsource.Event {
	event := pass(present...)
	event.Waiting = waiting

	for _, scope := range failed {
		event.Incomplete = append(event.Incomplete,
			flagsource.Incomplete{Scope: scope, Reason: flagsource.ReasonRefused, Detail: textDenied})
	}

	for _, scope := range waiting {
		event.Incomplete = append(
			event.Incomplete,
			flagsource.Incomplete{
				Scope:  scope,
				Reason: flagsource.ReasonUnavailable,
				Detail: "the first look has not ended",
			},
		)
	}

	return event
}

func refusedObject(key string, withDefinition bool) flagsource.Event {
	event := flagsource.Event{
		Kind: flagsource.KindUnreadable, Set: ref(key), Reason: flagsource.ReasonRefused, Detail: textDenied,
	}

	if withDefinition {
		event.Bytes = []byte(setNoName)
	}

	return event
}

type unreadCase struct {
	name         string
	restored     *flagdata.Restored
	expected     []flagsource.Scope
	events       []flagsource.Event
	wantUnread   []string // the sources of Status.Unread before the bound
	wantFailed   []string // the sources of the start error; nil when the start does not fail
	wantCauses   []string // texts that the start error holds
	wantReady    bool
	wantErrLines int // the ERROR lines of a failure while waiting
}

// A flag source blocks readiness, and fails the start at the bound, only while it could not be read at all and has
// never been read. Whatever was read of it (a listing, a definition of a flag set, one object) or restored from the
// cache directory counts as read for good.
func TestConsumer_Run_UnreadSources(t *testing.T) {
	t.Parallel()

	down := downScope()
	one := setEvent(setOne, setNoName, map[string]string{fileA: flagFile(1)})
	two := setEvent(setTwo, setSecond, map[string]string{fileB: flagFile(2)})
	cached := restoredOf(generationOf(t, one, pass(setOne)))

	tests := []unreadCase{
		{
			name:       "a source failed its first read while another still waits: the failed one is reported",
			expected:   []flagsource.Scope{down, srcPlace()},
			events:     []flagsource.Event{endOfPass(nil, []flagsource.Scope{down}, []flagsource.Scope{srcPlace()})},
			wantUnread: []string{down.String()},
			wantFailed: []string{down.String(), srcPlace().String()},
			wantCauses: []string{down.String() + ": refused: " + textDenied}, wantErrLines: 1,
		},
		{
			name:       "a source that only waits is not reported as failed",
			expected:   []flagsource.Scope{srcPlace()},
			events:     []flagsource.Event{endOfPass(nil, nil, []flagsource.Scope{srcPlace()})},
			wantFailed: []string{srcPlace().String()},
		},
		{
			name:     "the cache restored the only source, its live listing is pending: ready at the bound",
			restored: cached, expected: []flagsource.Scope{srcPlace()},
			events:    []flagsource.Event{endOfPass(nil, nil, []flagsource.Scope{srcPlace()})},
			wantReady: true,
		},
		{
			name:     "the cache restored the only source and no look ended at all: ready at the bound",
			restored: cached, expected: []flagsource.Scope{srcPlace()}, wantReady: true,
		},
		{
			name:     "a cache file of a connection that is not expected counts for nothing",
			restored: cached, expected: []flagsource.Scope{{Connection: connOther, Prefix: dirSets}},
			wantFailed: []string{connOther + "/" + dirSets},
		},
		{
			name: "a garbage cache file counts for nothing",
			restored: &flagdata.Restored{
				Document: []byte("not: [a manifest"),
			},
			expected:   []flagsource.Scope{srcPlace()},
			events:     []flagsource.Event{endOfPass(nil, nil, []flagsource.Scope{srcPlace()})},
			wantFailed: []string{srcPlace().String()},
		},
		{
			name:       "the listing works and every object is refused: not read, with the cause",
			expected:   []flagsource.Scope{srcPlace()},
			events:     []flagsource.Event{refusedObject(setOne, false), pass(setOne)},
			wantUnread: []string{srcPlace().String()}, wantFailed: []string{srcPlace().String()},
			wantCauses: []string{"refused", textDenied}, wantErrLines: 1,
		},
		{
			name:      "the definition was read and every flag file it names is refused: read",
			expected:  []flagsource.Scope{srcPlace()},
			events:    []flagsource.Event{refusedObject(setOne, true), pass(setOne)},
			wantReady: true,
		},
		{
			name:      "one of three objects unreadable: read",
			expected:  []flagsource.Scope{srcPlace()},
			events:    []flagsource.Event{one, two, refusedObject(setProd, false), pass(setOne, setTwo, setProd)},
			wantReady: true,
		},
		{
			name:      "a listing with no object: read",
			expected:  []flagsource.Scope{srcPlace()},
			events:    []flagsource.Event{pass()},
			wantReady: true,
		},
		{
			name:     "an exact key that another key lies below is no overlap",
			expected: []flagsource.Scope{keyPlace(setOne), keyPlace(setOne + "/child.yaml")},
			events: []flagsource.Event{
				one, endOfPass([]string{setOne}, []flagsource.Scope{keyPlace(setOne + "/child.yaml")}, nil),
			},
			wantUnread: []string{keyPlace(setOne + "/child.yaml").String()},
			wantFailed: []string{keyPlace(setOne + "/child.yaml").String()},
			wantCauses: []string{textDenied}, wantErrLines: 1,
		},
		{
			name:     "an exact key that another key starts with is no overlap",
			expected: []flagsource.Scope{keyPlace(setOne), keyPlace(setOne + ".bak")},
			events: []flagsource.Event{
				one, endOfPass([]string{setOne}, []flagsource.Scope{keyPlace(setOne + ".bak")}, nil),
			},
			wantUnread: []string{keyPlace(setOne + ".bak").String()},
			wantFailed: []string{keyPlace(setOne + ".bak").String()},
			wantCauses: []string{textDenied}, wantErrLines: 1,
		},
		{
			name:      "a failed prefix that is no source of its own does not hold a key source unread",
			expected:  []flagsource.Scope{keyPlace(setOne)},
			events:    []flagsource.Event{endOfPass(nil, []flagsource.Scope{srcPlace()}, nil)},
			wantReady: true,
		},
		{
			name:       "nested places: the outer one listed empty and the inner one waits: only the inner one is unread",
			expected:   []flagsource.Scope{srcPlace(), innerPlace()},
			events:     []flagsource.Event{endOfPass(nil, nil, []flagsource.Scope{innerPlace()})},
			wantFailed: []string{innerPlace().String()},
		},
		{
			name:       "nested places: the outer one listed and the inner one failed: only the inner one is unread",
			expected:   []flagsource.Scope{srcPlace(), innerPlace()},
			events:     []flagsource.Event{endOfPass(nil, []flagsource.Scope{innerPlace()}, nil)},
			wantUnread: []string{innerPlace().String()}, wantFailed: []string{innerPlace().String()},
			wantCauses: []string{innerPlace().String() + ": refused: " + textDenied}, wantErrLines: 1,
		},
		{
			name:       "nested places: the inner one listed and the outer one failed: only the outer one is unread",
			expected:   []flagsource.Scope{srcPlace(), innerPlace()},
			events:     []flagsource.Event{endOfPass(nil, []flagsource.Scope{srcPlace()}, nil)},
			wantUnread: []string{srcPlace().String()}, wantFailed: []string{srcPlace().String()},
			wantCauses: []string{srcPlace().String() + ": refused: " + textDenied}, wantErrLines: 1,
		},
		{
			name:      "nested places: the outer one listed first, the inner one next: ready",
			expected:  []flagsource.Scope{srcPlace(), innerPlace()},
			events:    []flagsource.Event{endOfPass(nil, nil, []flagsource.Scope{innerPlace()}), pass()},
			wantReady: true,
		},
		{
			name:      "nested places: the inner one listed first, the outer one next: ready",
			expected:  []flagsource.Scope{srcPlace(), innerPlace()},
			events:    []flagsource.Event{endOfPass(nil, nil, []flagsource.Scope{srcPlace()}), pass()},
			wantReady: true,
		},
		{
			name:     "nested places: a later failure of the outer one does not undo its read",
			expected: []flagsource.Scope{srcPlace(), innerPlace()},
			events: []flagsource.Event{
				endOfPass(nil, nil, []flagsource.Scope{innerPlace()}),
				endOfPass(nil, []flagsource.Scope{srcPlace()}, nil),
				pass(),
			},
			wantReady: true,
		},
		{
			name:     "the same prefix on two connections: the failure of one does not hold the other",
			expected: []flagsource.Scope{srcPlace(), {Connection: connOther, Prefix: dirSets}},
			events: []flagsource.Event{
				endOfPass(nil, []flagsource.Scope{{Connection: connOther, Prefix: dirSets}}, nil),
			},
			wantUnread:   []string{connOther + "/" + dirSets},
			wantFailed:   []string{connOther + "/" + dirSets},
			wantCauses:   []string{textDenied},
			wantErrLines: 1,
		},
		{
			name:     "a failed place written without the closing slash is the place of its source",
			expected: []flagsource.Scope{srcPlace()},
			events: []flagsource.Event{
				endOfPass(nil, []flagsource.Scope{{Connection: connSrc, Prefix: "flagsets"}}, nil),
			},
			wantUnread: []string{"src/flagsets"}, wantFailed: []string{srcPlace().String()},
			wantCauses: []string{textDenied}, wantErrLines: 1,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			runUnread(t, &tt)
		})
	}
}

func runUnread(t *testing.T, tt *unreadCase) {
	t.Helper()

	synctest.Test(t, func(t *testing.T) {
		logs := &syncLogs{}

		var (
			mu       sync.Mutex
			failures []error
			ready    bool
		)

		cons := flagdata.New(&flagdata.Config{
			Applier:       &recorder{},
			Now:           newFakeClock().Now,
			StartDeadline: time.Now().Add(unreadBound),
			Expected:      tt.expected,
			Logger:        slog.New(slog.NewJSONHandler(logs, nil)),
			OnReady: func(context.Context) {
				mu.Lock()
				defer mu.Unlock()

				ready = true
			},
			OnStartFailed: func(_ context.Context, err error) {
				mu.Lock()
				defer mu.Unlock()

				failures = append(failures, err)
			},
		})

		if tt.restored != nil {
			cons.Seed(tt.restored)
		}

		ctx, cancel := context.WithCancel(t.Context())
		events := make(chan flagsource.Event)
		done := make(chan error, 1)

		go func() { done <- cons.Run(ctx, events) }()

		for i := range tt.events {
			events <- tt.events[i]
		}

		synctest.Wait()

		unread := make([]string, 0, len(cons.Status().Unread))
		for _, un := range cons.Status().Unread {
			unread = append(unread, un.Source)
		}

		assert.ElementsMatch(t, tt.wantUnread, unread, "the sources that failed their first read")
		assert.Equal(
			t,
			tt.wantErrLines,
			strings.Count(logs.String(), "has never been read: the relay is not ready until"),
		)

		time.Sleep(unreadBound)
		synctest.Wait()

		assert.Equal(t, tt.wantReady, cons.Status().Ready, "ready at the bound")
		mu.Lock()
		defer mu.Unlock()

		assert.Equal(t, tt.wantReady, ready)

		if tt.wantFailed == nil {
			assert.Empty(t, failures, "the start does not fail")
		} else {
			require.Len(t, failures, 1, "the owner is told once")

			var startErr *flagdata.StartError

			require.ErrorAs(t, failures[0], &startErr)
			assert.Equal(t, tt.wantFailed, startErr.Sources, "a start error always names its sources")

			for _, cause := range tt.wantCauses {
				assert.Contains(t, failures[0].Error(), cause)
			}

			assert.Equal(
				t,
				1,
				strings.Count(logs.String(), "the start timeout is over and a flag source was never read"),
				"one line at the bound",
			)
		}

		cancel()
		require.NoError(t, <-done)
	})
}
