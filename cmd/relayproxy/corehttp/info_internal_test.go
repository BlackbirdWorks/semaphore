package corehttp

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/controlsource"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/model"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/relaycore"
	"github.com/blackbirdworks/semaphore/internal/eventaccel"
	"github.com/blackbirdworks/semaphore/internal/manifestreader"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
)

// TestConfigInfo pins the objects of /info for the states the e2e scenarios cannot reach: a stale object keeps its held
// checksum, shows the listed one and the closed reason; free text never appears.
const (
	usedName   = "used"
	unusedName = "unused"
	staleName  = "stale-obj"
	kindFlags  = "flags"
	fineName   = "fine"
	sameSum    = "same"
	outIgnore  = "ignored"
	outApply   = "applied"
	outReject  = "rejected"
)

func TestConfigInfo(t *testing.T) {
	t.Parallel()

	now := clock.Now()
	synced := now.Add(-90 * time.Second)

	status := relaycore.Status{
		Accelerator: &eventaccel.Status{
			State: eventaccel.StateDegraded, LastMessage: synced, ReceiveErrors: 3, MinInterval: 10 * time.Second,
			DeleteErrors: 2, LastDeleteError: synced,
			Messages: map[string]uint64{"matched": 2, "skipped": 5, "malformed": 1},
			Polls:    map[string]uint64{"requested": 2, "unneeded": 0},
		},
		Reloads: relaycore.ReloadStats{
			Applied: 2, Rejected: 1, LastSuccess: synced,
			LastRound:    &relaycore.RoundSummary{At: now, Outcome: outIgnore, Code: "unchanged", Generation: 4},
			LastApplied:  &relaycore.RoundSummary{At: synced, Outcome: outApply, Code: outApply, Generation: 4},
			LastRejected: &relaycore.RoundSummary{At: now, Outcome: outReject, Code: "vetoed", Generation: 5},
		},
		Source: controlsource.Status{
			Reader: manifestreader.Status{
				LastSync: synced,
				Failures: []manifestreader.ObjectFailure{
					{Name: staleName, State: manifestreader.StateStale, Reason: "timeout", Checksum: "listed"},
				},
			},
			Runtime: &flagruntime.Status{
				Generation: 4, Snapshot: 5, PendingRestart: []string{"exporters"},
				Objects: map[string]*flagruntime.ObjectStatus{
					staleName: {Name: staleName, Kind: kindFlags, State: flagruntime.ObjectStale, Checksum: "held",
						Reason: "secret text", Flags: 3},
					fineName: {Name: fineName, Kind: kindFlags, State: flagruntime.ObjectOK, Checksum: sameSum},
				},
				FlagSets: map[string]*flagruntime.FlagSetStatus{
					"b": {Name: "b", State: flagruntime.StateDegraded, APIKeys: 2, Problems: []flagruntime.Problem{
						{Code: flagruntime.CodeSourceDegraded, Subject: staleName, Reason: "secret text"},
					}},
					"a": {Name: "a", State: flagruntime.StateServing, Flags: 3},
				},
				Withdrawn: []flagruntime.WithdrawnSet{{Name: "w", Generation: 4}},
			},
		},
	}

	want := model.ConfigInfo{
		EventAccelerator: &model.EventAcceleratorInfo{
			State: "degraded", LastMessage: &synced, ReceiveErrors: 3, MinIntervalSeconds: 10,
			DeleteErrors: 2, LastDeleteError: &synced,
			Messages: map[string]uint64{"matched": 2, "skipped": 5, "malformed": 1},
			Polls:    map[string]uint64{"requested": 2, "unneeded": 0},
		},
		Public:       model.PublicInfo{Sets: []string{}, Flags: 0, Present: false},
		LastReload:   model.ReloadInfo{At: &now, Outcome: outIgnore, Code: "unchanged", Generation: 4},
		LastApplied:  model.ReloadInfo{At: &synced, Outcome: outApply, Code: outApply, Generation: 4},
		LastRejected: &model.ReloadInfo{At: &now, Outcome: outReject, Code: "vetoed", Generation: 5},
		Staleness:    model.StalenessInfo{LastConfirmed: &synced, LastSuccessfulReload: &synced, AgeSeconds: 90},
		Reloads:      map[string]uint64{outApply: 2, outReject: 1, outIgnore: 0},
		FlagSets: []model.FlagSetInfo{
			{Name: "a", State: "ready", Problems: []model.ProblemInfo{}, Flags: 3},
			{Name: "b", State: "degraded", APIKeys: 2,
				Problems: []model.ProblemInfo{{Code: "source-degraded", Subject: staleName}}},
		},
		Objects: []model.ObjectInfo{
			{Name: fineName, Kind: kindFlags, State: "ok", ChecksumHeld: sameSum, ChecksumListed: sameSum},
			{Name: staleName, Kind: kindFlags, State: "stale", Reason: "timeout", ChecksumHeld: "held",
				ChecksumListed: "listed", Flags: 3},
		},
		Withdrawn:      []model.WithdrawnInfo{{Name: "w", Generation: 4}},
		PendingRestart: []string{"exporters"},
		Generation:     4, Snapshot: 5,
	}

	assert.Equal(t, want, configInfo(&status, now))
}

// TestConfigInfo_NoRuntime pins /info before any runtime: empty lists, not null.
func TestConfigInfo_NoRuntime(t *testing.T) {
	t.Parallel()

	got := configInfo(&relaycore.Status{}, clock.Now())

	assert.Equal(t, map[string]uint64{outApply: 0, outReject: 0, outIgnore: 0}, got.Reloads)
	assert.Equal(t, []model.FlagSetInfo{}, got.FlagSets)
	assert.Equal(t, []model.ObjectInfo{}, got.Objects)
	assert.Equal(t, []string{}, got.PendingRestart)
	assert.Equal(t, model.StalenessInfo{}, got.Staleness)
}

// keptFlags of /info counts the flags that a restart would lose: the rejected flags that are still served from an
// earlier version, in the objects that a flag set serves from.
func TestConfigInfoKeptFlagsCountOnlyTheObjectsAFlagSetUses(t *testing.T) {
	t.Parallel()

	kept := []flagruntime.FlagRejection{{Flag: "x", Kept: true}, {Flag: "y"}, {Flag: "z", Kept: true}}
	objects := map[string]*flagruntime.ObjectStatus{
		usedName:   {Name: usedName, Kind: kindFlags, State: flagruntime.ObjectOK, Rejected: kept},
		unusedName: {Name: unusedName, Kind: kindFlags, State: flagruntime.ObjectOK, Rejected: kept},
	}

	tests := []struct {
		sets map[string]*flagruntime.FlagSetStatus
		name string
		// wantKept is config.state.keptFlags, wantPerObject the sum of objects[].kept
		wantKept      int
		wantPerObject int
	}{
		{
			name: "an object no flag set uses is not counted", wantKept: 2, wantPerObject: 4,
			sets: map[string]*flagruntime.FlagSetStatus{"a": {Name: "a", Sources: []string{usedName}}},
		},
		{
			name: "both objects used", wantKept: 4, wantPerObject: 4,
			sets: map[string]*flagruntime.FlagSetStatus{"a": {Name: "a", Sources: []string{usedName, unusedName}}},
		},
		{name: "no flag set", sets: map[string]*flagruntime.FlagSetStatus{}, wantKept: 0, wantPerObject: 4},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			status := relaycore.Status{Source: controlsource.Status{
				Runtime: &flagruntime.Status{Objects: objects, FlagSets: tt.sets},
			}}

			got := configInfo(&status, clock.Now())
			assert.Equal(t, tt.wantKept, got.State.KeptFlags)

			perObject := 0
			for _, obj := range got.Objects {
				perObject += obj.Kept
			}

			assert.Equal(t, tt.wantPerObject, perObject, "the count per object stays: it says which object has them")
		})
	}
}
