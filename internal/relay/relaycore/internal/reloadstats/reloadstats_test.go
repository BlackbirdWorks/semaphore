package reloadstats_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore/internal/reloadstats"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

func TestMain(m *testing.M) {
	clocktest.Freeze()
	m.Run()
}

func TestCounter_Record(t *testing.T) {
	t.Parallel()

	round := func(outcome flagruntime.Outcome, code string, gen uint64) flagruntime.RoundResult {
		var res flagruntime.RoundResult

		res.Outcome, res.Code, res.Generation = outcome, code, gen

		return res
	}
	summary := func(outcome, code string, gen uint64) *reloadstats.RoundSummary {
		return &reloadstats.RoundSummary{At: clock.Now().UTC(), Outcome: outcome, Code: code, Generation: gen}
	}

	applied := flagruntime.OutcomeApplied
	rejected := flagruntime.OutcomeRejected
	ignored := flagruntime.OutcomeIgnored

	tests := []struct {
		name   string
		rounds []flagruntime.RoundResult
		want   reloadstats.Stats
	}{
		{name: "none", want: reloadstats.Stats{}},
		{
			name: "rejected then ignored keeps the rejection",
			rounds: []flagruntime.RoundResult{
				round(applied, "applied", 1), round(rejected, "invalid-content", 2), round(ignored, "unchanged", 1),
			},
			want: reloadstats.Stats{
				Applied: 1, Rejected: 1, Ignored: 1, LastSuccess: clock.Now().UTC(),
				LastRound:    summary("ignored", "unchanged", 1),
				LastApplied:  summary("applied", "applied", 1),
				LastRejected: summary("rejected", "invalid-content", 2),
			},
		},
		{
			name: "rejected then applied clears the rejection",
			rounds: []flagruntime.RoundResult{
				round(rejected, "vetoed", 2), round(applied, "applied", 3),
			},
			want: reloadstats.Stats{
				Applied: 1, Rejected: 1, LastSuccess: clock.Now().UTC(),
				LastRound:   summary("applied", "applied", 3),
				LastApplied: summary("applied", "applied", 3),
			},
		},
		{
			name:   "only rejected leaves no success",
			rounds: []flagruntime.RoundResult{round(rejected, "vetoed", 2)},
			want: reloadstats.Stats{
				Rejected:     1,
				LastRound:    summary("rejected", "vetoed", 2),
				LastRejected: summary("rejected", "vetoed", 2),
			},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var counter reloadstats.Counter
			for _, r := range tt.rounds {
				counter.Record(&r)
			}

			assert.Equal(t, tt.want, counter.Snapshot())
		})
	}
}

func TestCounter_RecordRejected(t *testing.T) {
	t.Parallel()

	rejected := func(checksum string, flags ...flagruntime.FlagRejection) map[string]*flagruntime.ObjectStatus {
		return map[string]*flagruntime.ObjectStatus{
			"flags": {Name: "flags", Checksum: checksum, Rejected: flags},
		}
	}
	kept := flagruntime.FlagRejection{Flag: "a", Kept: true}
	dropped := flagruntime.FlagRejection{Flag: "b"}

	type round struct {
		objects map[string]*flagruntime.ObjectStatus
		res     flagruntime.RoundResult
	}

	content := flagruntime.RoundResult{Outcome: flagruntime.OutcomeApplied, ContentApplied: true}
	noContent := flagruntime.RoundResult{Outcome: flagruntime.OutcomeApplied}
	vetoed := flagruntime.RoundResult{Outcome: flagruntime.OutcomeRejected, ContentApplied: true}

	tests := []struct {
		want   map[string]uint64
		name   string
		rounds []round
	}{
		{name: "no round", want: nil},
		{
			name:   "kept and dropped",
			rounds: []round{{res: content, objects: rejected("x", kept, dropped)}},
			want:   map[string]uint64{reloadstats.RejectedKept: 1, reloadstats.RejectedDropped: 1},
		},
		{
			name:   "same checksum counts once",
			rounds: []round{{res: content, objects: rejected("x", kept)}, {res: content, objects: rejected("x", kept)}},
			want:   map[string]uint64{reloadstats.RejectedKept: 1},
		},
		{
			name:   "new checksum counts again",
			rounds: []round{{res: content, objects: rejected("x", kept)}, {res: content, objects: rejected("y", kept)}},
			want:   map[string]uint64{reloadstats.RejectedKept: 2},
		},
		{
			name: "no content or not applied counts nothing",
			rounds: []round{
				{res: noContent, objects: rejected("x", kept)},
				{res: vetoed, objects: rejected("x", kept)},
			},
			want: nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var counter reloadstats.Counter
			for _, r := range tt.rounds {
				counter.RecordRejected(&r.res, r.objects)
			}

			assert.Equal(t, tt.want, counter.Snapshot().FlagsRejected)
		})
	}
}
