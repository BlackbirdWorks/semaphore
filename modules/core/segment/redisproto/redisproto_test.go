package redisproto_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"maps"
	"net"
	"os"
	"slices"
	"strconv"
	"syscall"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/redisproto"
)

const (
	noneName    = "none"
	keysNS      = "m:a:"
	setKey      = "k:a"
	versionKeyA = "v:a"
)

func TestClass(t *testing.T) {
	t.Parallel()

	tests := []struct {
		want  string
		class redisproto.Class
	}{
		{noneName, redisproto.ClassNone},
		{"canceled", redisproto.ClassCanceled},
		{"timeout", redisproto.ClassTimeout},
		{"unavailable", redisproto.ClassUnavailable},
		{"server", redisproto.ClassServer},
		{"protocol", redisproto.ClassProtocol},
		{"invalid", redisproto.Class(99)},
	}

	for _, tt := range tests {
		t.Run(tt.want, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.class.String())
		})
	}

	assert.Equal(t, []redisproto.Class{
		redisproto.ClassCanceled, redisproto.ClassTimeout, redisproto.ClassUnavailable,
		redisproto.ClassServer, redisproto.ClassProtocol,
	}, redisproto.Classes())
}

func TestAnswered(t *testing.T) {
	t.Parallel()

	err := fmt.Errorf("wrapped: %w", redisproto.AnsweredError("store said no"))

	assert.True(t, segment.IsStoreAnswered(err))
	assert.EqualError(t, redisproto.AnsweredError("store said no"), "store said no")
}

func TestCounters(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		obs  []redisproto.Observation
		want redisproto.Stats
	}{
		{name: noneName, want: redisproto.Stats{Failures: map[string]uint64{}}},
		{
			name: "sums and failures",
			obs: []redisproto.Observation{
				{
					Lookups:    3,
					Answered:   2,
					Unknown:    1,
					RoundTrips: 1,
					Duration:   time.Second,
					Failure:    redisproto.ClassTimeout,
				},
				{Lookups: 2, Answered: 2, Oversized: 1, RoundTrips: 2, Duration: time.Second},
				{Lookups: 1, Unknown: 1, Failure: redisproto.ClassTimeout},
			},
			want: redisproto.Stats{
				Calls: 3, Lookups: 6, Answered: 4, Unknown: 2, Oversized: 1, RoundTrips: 3,
				Duration: 2 * time.Second, Failures: map[string]uint64{"timeout": 2},
			},
		},
		{
			name: "a cancelled call is counted apart from the failures of the store",
			obs: []redisproto.Observation{
				{Lookups: 1, Unknown: 1, Failure: redisproto.ClassCanceled},
				{Lookups: 1, Unknown: 1, Failure: redisproto.ClassCanceled},
				{Lookups: 1, Unknown: 1, Failure: redisproto.ClassServer},
			},
			want: redisproto.Stats{
				Calls: 3, Lookups: 3, Unknown: 3, Canceled: 2, Failures: map[string]uint64{"server": 1},
			},
		},
		{
			name: "invalid values are ignored",
			obs: []redisproto.Observation{
				{Lookups: -1, Answered: -1, Unknown: -1, Oversized: -1, RoundTrips: -1, Duration: -1, Failure: 99},
			},
			want: redisproto.Stats{Calls: 1, Failures: map[string]uint64{}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var counters redisproto.Counters

			var observer redisproto.Observer = &counters

			for _, obs := range tt.obs {
				observer.Observe(obs)
			}

			assert.Equal(t, tt.want, counters.Snapshot())
		})
	}
}

func TestProbeKeys(t *testing.T) {
	t.Parallel()

	const sharedKey = "shared:{x}"

	many := map[string]redisproto.SegmentOptions{}
	for i := range redisproto.MaxInitProbes + 4 {
		many[fmt.Sprintf("s%02d", i)] = redisproto.SegmentOptions{
			Layout: redisproto.LayoutSet, Key: fmt.Sprintf("ns%02d:{s}", i),
		}
	}

	tests := []struct {
		name     string
		segs     map[string]redisproto.SegmentOptions
		wantSets []string
		wantKeys []string
	}{
		{name: noneName},
		{
			name: "one probe per namespace, by the first name",
			segs: map[string]redisproto.SegmentOptions{
				"b": {Layout: redisproto.LayoutSet, Key: "p:{b}"},
				"a": {Layout: redisproto.LayoutSet, Key: "p:{a}"},
				"c": {Layout: redisproto.LayoutSet, Key: "other"},
			},
			wantSets: []string{"p:{a}", "other"},
		},
		{
			name: "keys layout probes a member key",
			segs: map[string]redisproto.SegmentOptions{
				"a": {Layout: redisproto.LayoutKeys, Key: keysNS},
				"b": {Layout: redisproto.LayoutKeys, Key: keysNS},
				"c": {Layout: redisproto.LayoutSet, Key: keysNS},
			},
			wantSets: []string{keysNS},
			wantKeys: []string{keysNS + redisproto.ProbeID},
		},
		{
			name: "one key under two rules is probed once",
			segs: map[string]redisproto.SegmentOptions{
				"a": {Layout: redisproto.LayoutSet, Key: sharedKey, MissingKey: redisproto.MissingNotMember},
				"b": {Layout: redisproto.LayoutSet, Key: sharedKey, MissingKey: redisproto.MissingUnknown},
			},
			wantSets: []string{sharedKey},
		},
		{name: "capped", segs: many, wantSets: cappedSets()},
		{
			name: "a set that says unknown keeps its probe against the cap",
			segs: withUnknownLast(many), wantSets: withUnknownFirstOfClass(),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sets, keys := redisproto.ProbeKeys(tt.segs)

			assert.Equal(t, tt.wantSets, sets)
			assert.Equal(t, tt.wantKeys, keys)
		})
	}
}

// withUnknownLast adds a set that says unknown and sorts after every name of segs.
func withUnknownLast(segs map[string]redisproto.SegmentOptions) map[string]redisproto.SegmentOptions {
	out := maps.Clone(segs)
	out["z"] = redisproto.SegmentOptions{
		Layout: redisproto.LayoutSet, Key: "last:{z}", MissingKey: redisproto.MissingUnknown,
	}

	return out
}

// withUnknownFirstOfClass is the probes of withUnknownLast: the first namespace of each class goes first.
func withUnknownFirstOfClass() []string {
	capped := cappedSets()

	return slices.Concat(capped[:1], []string{"last:{z}"}, capped[1:redisproto.MaxInitProbes-1])
}

func cappedSets() []string {
	out := make([]string, 0, redisproto.MaxInitProbes)
	for i := range redisproto.MaxInitProbes {
		out = append(out, fmt.Sprintf("ns%02d:{s}", i))
	}

	return out
}

func TestSnapshotProbes(t *testing.T) {
	t.Parallel()

	segs := map[string]redisproto.SegmentOptions{
		"a":    {Layout: redisproto.LayoutSet, Key: setKey, VersionKey: versionKeyA, Snapshot: true},
		"b":    {Layout: redisproto.LayoutSet, Key: setKey, VersionKey: versionKeyA, Snapshot: true},
		"c":    {Layout: redisproto.LayoutKeys, Key: "k:c:", VersionKey: "v:c", Snapshot: true},
		"d":    {Layout: redisproto.LayoutSet, Key: "k:d", VersionKey: "v:d"},
		"last": {Layout: redisproto.LayoutSet, Key: "k:l", Snapshot: true},
	}

	tests := []struct {
		name   string
		want   []redisproto.SnapshotProbe
		budget int
	}{
		{name: "no budget", budget: 0},
		{
			name: "one budget", budget: 1,
			want: []redisproto.SnapshotProbe{{Name: redisproto.CommandSScan, Key: setKey}},
		},
		{
			name: "each key once, by segment name", budget: 10,
			want: []redisproto.SnapshotProbe{
				{Name: redisproto.CommandSScan, Key: setKey},
				{Name: redisproto.CommandGet, Key: versionKeyA},
				{Name: redisproto.CommandGet, Key: "v:c"},
				{Name: redisproto.CommandSScan, Key: "k:l"},
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, redisproto.SnapshotProbes(segs, tt.budget))
		})
	}
}

// withRules adds a set that says unknown and a set that says notMember to the segments.
func withRules(segs map[string]redisproto.SegmentOptions) map[string]redisproto.SegmentOptions {
	out := maps.Clone(segs)
	out["u"] = redisproto.SegmentOptions{Layout: redisproto.LayoutSet, Key: "u", MissingKey: redisproto.MissingUnknown}
	out["n"] = redisproto.SegmentOptions{
		Layout: redisproto.LayoutSet, Key: "n", MissingKey: redisproto.MissingNotMember,
	}

	return out
}

func TestPlanProbes(t *testing.T) {
	t.Parallel()

	snap := map[string]redisproto.SegmentOptions{}
	for i := range redisproto.MaxInitProbes + 2 {
		snap[fmt.Sprintf("s%02d", i)] = redisproto.SegmentOptions{
			Layout: redisproto.LayoutSet, Key: fmt.Sprintf("k%02d", i), Snapshot: true,
		}
	}

	tests := []struct {
		segs      map[string]redisproto.SegmentOptions
		name      string
		sets      []string
		keys      []string
		wantSets  int
		wantKeys  int
		wantSnaps int
	}{
		{name: "nothing"},
		{name: "lookups only", sets: []string{"a", "b"}, keys: []string{"c"}, wantSets: 2, wantKeys: 1},
		{
			name: "a lookup probe keeps one place against many snapshot probes",
			sets: []string{"a", "b"}, segs: snap,
			wantSets: 1, wantSnaps: redisproto.MaxInitProbes - 1,
		},
		{
			name: "a lookup probe keeps a place for each missing key rule",
			sets: []string{"a", "b", "c"}, segs: withRules(snap),
			wantSets: 3, wantSnaps: redisproto.MaxInitProbes - 3,
		},
		{
			name: "snapshot probes alone", segs: snap, wantSnaps: redisproto.MaxInitProbes,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sets, keys, snaps := redisproto.PlanProbes(tt.sets, tt.keys, tt.segs)

			assert.Len(t, sets, tt.wantSets)
			assert.Len(t, keys, tt.wantKeys)
			assert.Len(t, snaps, tt.wantSnaps)
		})
	}
}

func TestIsTransportErr(t *testing.T) {
	t.Parallel()

	errExtra := os.ErrClosed

	tests := []struct {
		name  string
		err   error
		extra []error
		want  bool
	}{
		{name: "nil", want: false},
		{name: "eof", err: fmt.Errorf("read: %w", io.EOF), want: true},
		{name: "unexpected eof", err: io.ErrUnexpectedEOF, want: true},
		{name: "closed conn", err: net.ErrClosed, want: true},
		{name: "context canceled", err: context.Canceled, want: true},
		{name: "deadline", err: context.DeadlineExceeded, want: true},
		{name: "reset", err: syscall.ECONNRESET, want: true},
		{name: "broken pipe", err: syscall.EPIPE, want: true},
		{name: "net error", err: &net.OpError{Op: "dial", Err: syscall.ECONNREFUSED}, want: true},
		{name: "extra is named", err: errExtra, extra: []error{errExtra}, want: true},
		{name: "extra is not named", err: errExtra, want: false},
		{name: "parse error", err: strconv.ErrSyntax, extra: []error{errExtra}, want: false},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, redisproto.IsTransportErr(tt.err, tt.extra...))
		})
	}
}

func TestIsWrongTypeReply(t *testing.T) {
	t.Parallel()

	assert.True(t, redisproto.IsWrongTypeReply("WRONGTYPE Operation against a key holding the wrong kind of value"))
	assert.False(t, redisproto.IsWrongTypeReply("LOADING Redis is loading the dataset in memory"))
	assert.False(t, redisproto.IsWrongTypeReply(""))
}

var errDial = errors.New("dial refused")

type timeoutError struct{}

func (timeoutError) Error() string { return "i/o timeout" }
func (timeoutError) Timeout() bool { return true }

func (timeoutError) Temporary() bool { return true }

func TestClassify(t *testing.T) {
	t.Parallel()

	wrapped := func(err error) error { return fmt.Errorf("client: %w", err) }

	tests := []struct {
		err     error
		name    string
		call    redisproto.Call
		reading redisproto.Reading
		want    redisproto.Class
	}{
		{name: "the caller cancelled", err: errDial, call: redisproto.Call{Caller: context.Canceled},
			want: redisproto.ClassCanceled},
		{name: "the error is a cancel", err: wrapped(context.Canceled), want: redisproto.ClassCanceled},
		{name: "the context of the call was cancelled", err: errDial, call: redisproto.Call{Timer: context.Canceled},
			want: redisproto.ClassCanceled},
		{name: "a cancel wins over a late deadline", err: context.Canceled,
			call: redisproto.Call{Timer: context.DeadlineExceeded}, want: redisproto.ClassCanceled},
		{name: "the call deadline passed", err: errDial, call: redisproto.Call{Timer: context.DeadlineExceeded},
			want: redisproto.ClassTimeout},
		{name: "the caller deadline passed", err: errDial, call: redisproto.Call{Caller: context.DeadlineExceeded},
			want: redisproto.ClassCanceled},
		{name: "the caller deadline and the call deadline passed", err: context.DeadlineExceeded,
			call: redisproto.Call{Caller: context.DeadlineExceeded, Timer: context.DeadlineExceeded},
			want: redisproto.ClassCanceled},
		{name: "the error is a deadline", err: wrapped(context.DeadlineExceeded), want: redisproto.ClassTimeout},
		{name: "a network timeout", err: timeoutError{}, want: redisproto.ClassTimeout},
		{name: "a reply of the wrong shape", err: errDial, reading: redisproto.Reading{Protocol: true},
			call: redisproto.Call{Timer: context.DeadlineExceeded}, want: redisproto.ClassProtocol},
		{name: "an error reply", err: errDial, reading: redisproto.Reading{Reply: true}, want: redisproto.ClassServer},
		{name: "a lost connection", err: errDial, want: redisproto.ClassUnavailable},
		{name: "a lost connection of a provider that was shut down", err: errDial, call: redisproto.Call{Closed: true},
			want: redisproto.ClassCanceled},
		{name: "an error reply of a provider that was shut down", err: errDial, call: redisproto.Call{Closed: true},
			reading: redisproto.Reading{Reply: true}, want: redisproto.ClassServer},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, redisproto.Classify(tt.err, tt.call, tt.reading))
		})
	}
}

func TestCallerDeadline(t *testing.T) {
	t.Parallel()

	tests := []struct {
		err  error
		name string
		want bool
	}{
		{name: "no error"},
		{name: "a cancel", err: context.Canceled},
		{name: "a deadline", err: context.DeadlineExceeded, want: true},
		{name: "a wrapped deadline", err: fmt.Errorf("x: %w", context.DeadlineExceeded), want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, redisproto.CallerDeadline(tt.err))
		})
	}
}
