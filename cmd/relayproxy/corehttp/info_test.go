package corehttp_test

import (
	"context"
	"encoding/json"
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/api"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/controlsource"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/corehttp"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/events"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagruntime"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/model"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/relaycore"
	"github.com/blackbirdworks/semaphore/internal/eventaccel"
	"github.com/blackbirdworks/semaphore/internal/manifestreader"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
)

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

	nameNoRuntime = "no runtime"
	nameShared    = "shared"
	stateDegraded = "degraded"
	stateReady    = "ready"
)

// statusSource is a core that has a fixed status and no flag set: /info answers from the status.
type statusSource struct {
	corehttp.NoWork

	holder *flagruntime.Holder
	status relaycore.Status
}

func (s *statusSource) Holder() *flagruntime.Holder     { return s.holder }
func (*statusSource) Evaluator() *flagruntime.Evaluator { return nil }
func (s *statusSource) Status() relaycore.Status        { return s.status }
func (*statusSource) Collect(events.Event) bool         { return false }
func (*statusSource) DropNotPublic(int)                 {}
func (*statusSource) Refresh(context.Context) (relaycore.RefreshResult, error) {
	return relaycore.RefreshResult{}, nil
}

// infoConfig serves /info of a core with the status and returns the config part of the answer, as JSON.
func infoConfig(t *testing.T, status *relaycore.Status) []byte {
	t.Helper()

	streams := corehttp.NewStreams(t.Context())

	t.Cleanup(func() { assert.NoError(t, streams.Close(context.Background())) })

	srv, err := corehttp.New(
		&statusSource{holder: flagruntime.NewHolder(), status: *status},
		&corehttp.Config{Settings: &api.Settings{}, Streams: streams},
	)
	require.NoError(t, err)

	code, _, body := do(t, http.MethodGet, serve(t, &srv)+"/info", "", nil)
	require.Equal(t, http.StatusOK, code)

	var info struct {
		Config json.RawMessage `json:"config"`
	}

	require.NoError(t, json.Unmarshal(body, &info))

	return info.Config
}

func infoOfStatus(t *testing.T, status *relaycore.Status) model.ConfigInfo {
	t.Helper()

	var cfg model.ConfigInfo

	require.NoError(t, json.Unmarshal(infoConfig(t, status), &cfg))

	return cfg
}

// TestInfo pins the objects of /info for the states the e2e scenarios cannot reach: a stale object keeps its held
// checksum, shows the listed one and the closed reason; free text never appears. Before any runtime the lists are
// empty, not null.
func TestInfo(t *testing.T) {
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

	wantFull := model.ConfigInfo{
		EventAccelerator: &model.EventAcceleratorInfo{
			State: stateDegraded, LastMessage: &synced, ReceiveErrors: 3, MinIntervalSeconds: 10,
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
			{Name: "a", State: stateReady, Problems: []model.ProblemInfo{}, Flags: 3},
			{Name: "b", State: stateDegraded, APIKeys: 2,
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

	wantNone := model.ConfigInfo{
		Reloads:        map[string]uint64{outApply: 0, outReject: 0, outIgnore: 0},
		FlagSets:       []model.FlagSetInfo{},
		Objects:        []model.ObjectInfo{},
		Withdrawn:      []model.WithdrawnInfo{},
		PendingRestart: []string{},
		Public:         model.PublicInfo{Sets: []string{}, Flags: 0, Present: false},
	}

	tests := []struct {
		status *relaycore.Status
		name   string
		want   model.ConfigInfo
	}{
		{name: "full runtime", status: &status, want: wantFull},
		{name: nameNoRuntime, status: &relaycore.Status{}, want: wantNone},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			want, err := json.Marshal(tt.want)
			require.NoError(t, err)

			assert.JSONEq(t, string(want), string(infoConfig(t, tt.status)))
		})
	}
}

// The kept flags of /info count the flags that a restart would lose: the rejected flags that are still served from an
// earlier version, in the objects that a flag set serves from.
func TestInfo_KeptFlags(t *testing.T) {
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

			got := infoOfStatus(t, &status)
			assert.Equal(t, tt.wantKept, got.State.KeptFlags)

			perObject := 0
			for _, obj := range got.Objects {
				perObject += obj.Kept
			}

			assert.Equal(t, tt.wantPerObject, perObject, "the count per object stays: it says which object has them")
		})
	}
}

// A connection that has a request limit shows its limit and what it refused in /info; without one, nothing shows.
func TestInfo_RequestLimits(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		limits []relaycore.RequestLimitStatus
		want   []model.RequestLimitInfo
	}{
		{name: "none"},
		{
			name: "two connections",
			limits: []relaycore.RequestLimitStatus{
				{Connection: "a", MaxPerSecond: 5, Refused: 3}, {Connection: "b", MaxPerSecond: 1},
			},
			want: []model.RequestLimitInfo{
				{Connection: "a", MaxPerSecond: 5, Refused: 3}, {Connection: "b", MaxPerSecond: 1},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := infoOfStatus(t, &relaycore.Status{RequestLimits: tt.limits})
			assert.Equal(t, tt.want, got.RequestLimits)
		})
	}
}
