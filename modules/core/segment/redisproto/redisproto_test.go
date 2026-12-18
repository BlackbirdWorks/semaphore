package redisproto_test

import (
	"context"
	"fmt"
	"io"
	"maps"
	"net"
	"os"
	"slices"
	"strconv"
	"syscall"
	"testing"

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

func TestProbeKeys(t *testing.T) {
	t.Parallel()

	const sharedKey = "shared:{x}"

	many := map[string]redisproto.SegmentOptions{}
	for i := range redisproto.MaxInitProbes + 4 {
		many[fmt.Sprintf("s%02d", i)] = redisproto.SegmentOptions{
			Layout: segment.LayoutSet, Key: fmt.Sprintf("ns%02d:{s}", i),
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
				"b": {Layout: segment.LayoutSet, Key: "p:{b}"},
				"a": {Layout: segment.LayoutSet, Key: "p:{a}"},
				"c": {Layout: segment.LayoutSet, Key: "other"},
			},
			wantSets: []string{"p:{a}", "other"},
		},
		{
			name: "keys layout probes a member key",
			segs: map[string]redisproto.SegmentOptions{
				"a": {Layout: segment.LayoutKeys, Key: keysNS},
				"b": {Layout: segment.LayoutKeys, Key: keysNS},
				"c": {Layout: segment.LayoutSet, Key: keysNS},
			},
			wantSets: []string{keysNS},
			wantKeys: []string{keysNS + redisproto.ProbeID},
		},
		{
			name: "one key under two rules is probed once",
			segs: map[string]redisproto.SegmentOptions{
				"a": {Layout: segment.LayoutSet, Key: sharedKey, MissingKey: segment.MissingNotMember},
				"b": {Layout: segment.LayoutSet, Key: sharedKey, MissingKey: segment.MissingUnknown},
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
		Layout: segment.LayoutSet, Key: "last:{z}", MissingKey: segment.MissingUnknown,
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
		"a":    {Layout: segment.LayoutSet, Key: setKey, VersionKey: versionKeyA, Snapshot: true},
		"b":    {Layout: segment.LayoutSet, Key: setKey, VersionKey: versionKeyA, Snapshot: true},
		"c":    {Layout: segment.LayoutKeys, Key: "k:c:", VersionKey: "v:c", Snapshot: true},
		"d":    {Layout: segment.LayoutSet, Key: "k:d", VersionKey: "v:d"},
		"last": {Layout: segment.LayoutSet, Key: "k:l", Snapshot: true},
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
	out["u"] = redisproto.SegmentOptions{Layout: segment.LayoutSet, Key: "u", MissingKey: segment.MissingUnknown}
	out["n"] = redisproto.SegmentOptions{
		Layout: segment.LayoutSet, Key: "n", MissingKey: segment.MissingNotMember,
	}

	return out
}

func TestPlanProbes(t *testing.T) {
	t.Parallel()

	snap := map[string]redisproto.SegmentOptions{}
	for i := range redisproto.MaxInitProbes + 2 {
		snap[fmt.Sprintf("s%02d", i)] = redisproto.SegmentOptions{
			Layout: segment.LayoutSet, Key: fmt.Sprintf("k%02d", i), Snapshot: true,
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
