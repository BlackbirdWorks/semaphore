package corehttp_test

import (
	"context"
	"encoding/json/jsontext"
	jsonv2 "encoding/json/v2"
	"fmt"
	"net/http"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/cachestate"
	"github.com/blackbirdworks/semaphore/internal/eventaccel"
	"github.com/blackbirdworks/semaphore/internal/relay/api"
	"github.com/blackbirdworks/semaphore/internal/relay/api/opentelemetry"
	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/relay/flagdata"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/configmapstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/mongostore"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep"
	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentstore"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

const (
	kindDynamo     = "dynamodb"
	storeConnected = "connected"
	failureTimeout = "timeout"
	usedName       = "used"
	unusedName     = "unused"
	staleName      = "stale-obj"
	kindFlags      = "flags"
	fineName       = "fine"
	sameSum        = "same"
	outIgnore      = "ignored"
	outApply       = "applied"
	outReject      = "rejected"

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
func (*statusSource) CollectClient(events.Event) bool   { return false }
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
		&corehttp.Config{Settings: &api.Settings{
			MonitoringPort:           opsPort,
			Version:                  "",
			Mode:                     "",
			Host:                     "",
			MonitoringHost:           nil,
			UnixSocketMode:           nil,
			UnixSocketPath:           "",
			WebsocketAllowedOrigins:  nil,
			TLS:                      nil,
			MonitoringTLS:            nil,
			OfrepEventStream:         ofrep.EventStream{},
			Telemetry:                opentelemetry.Settings{},
			ValidateFlags:            semaphore.ValidateFlagsLimits{},
			EvaluationMaxBodyBytes:   0,
			CollectorMaxBodyBytes:    0,
			ConfigSyncMinInterval:    0,
			CollectorMaxEvents:       0,
			InProcessEvaluation:      false,
			AllowContextDateTime:     false,
			DisableSSE:               false,
			DisableWebsocket:         false,
			WebsocketPingInterval:    0,
			Port:                     0,
			EnableH2C:                false,
			Debug:                    false,
			Swagger:                  false,
			Pprof:                    false,
			ExposeLegacyMetrics:      false,
			DisableVersionHeader:     false,
			DisableSemaphoreMetadata: false,
		}, Streams: streams},
	)
	require.NoError(t, err)

	code, _, body := do(t, http.MethodGet, serveOps(t, &srv)+"/info", "", nil)
	require.Equal(t, http.StatusOK, code)

	var info struct {
		Config jsontext.Value `json:"config"`
	}

	require.NoError(t, jsonv2.Unmarshal(body, &info, jsonkit.Lenient()))

	return info.Config
}

func infoOfStatus(t *testing.T, status *relaycore.Status) model.ConfigInfo {
	t.Helper()

	var cfg model.ConfigInfo

	require.NoError(t, jsonv2.Unmarshal(infoConfig(t, status), &cfg, jsonkit.Lenient()))

	return cfg
}

// TestInfo pins the objects of /info for the states the e2e scenarios cannot reach: a stale object keeps its held
// checksum; free text never appears; the state of the change source and of the flag data is reported. Before any
// runtime the lists are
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
		FlagSources: relaycore.FlagSourcesStatus{
			Source: flagsource.Stats{
				LastPass:    synced,
				LastErrorAt: now,
				LastError:   "list: timeout",
				Passes:      7,
				Failures:    2,
				SlowReads:   1,
			},
			Data: flagdata.Status{
				ContentChecksum: "sum", Generation: 4, Passes: 6, Failures: 1, FlagSets: 2, Flags: 3,
				Objects: []flagspec.Object{
					{Name: "flagsets/a", Kind: flagspec.KindFlagSets, Connection: "c", Key: "flagsets/a.yaml",
						Checksum: flagspec.Checksum{Value: "abc"}, Size: 12},
				},
				Invalid: []flagdata.Problem{{File: "c/flagsets/b.yaml", Reason: "not valid", KeptPrevious: true}},
			},
		},
		Source: relaycore.SourceStatus{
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

	// the relay has one way to run: the state of the change source is always reported, empty before the first pass
	noSources := func() *model.FlagSourceInfo {
		return &model.FlagSourceInfo{Objects: []model.FlagSourceObjectInfo{}, Invalid: []model.FlagSourceInvalidInfo{}}
	}

	lastPass, lastErrorAt := synced, now

	wantFull := model.ConfigInfo{
		FlagSources: &model.FlagSourceInfo{
			LastPass:        &lastPass,
			LastErrorAt:     &lastErrorAt,
			ContentChecksum: "sum",
			LastError:       "list: timeout",
			Generation:      4,
			Passes:          7,
			Failures:        3,
			FlagSets:        2,
			Flags:           3,
			SlowReads:       1,
			Objects: []model.FlagSourceObjectInfo{
				{Name: "flagsets/a", Kind: flagspec.KindFlagSets, Connection: "c", Key: "flagsets/a.yaml",
					Checksum: "abc", Size: 12},
			},
			Invalid: []model.FlagSourceInvalidInfo{
				{File: "c/flagsets/b.yaml", Reason: "not valid", KeptPrevious: true},
			},
		},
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
			{Name: staleName, Kind: kindFlags, State: "stale", ChecksumHeld: "held", Flags: 3},
		},
		Withdrawn:      []model.WithdrawnInfo{{Name: "w", Generation: 4}},
		PendingRestart: []string{"exporters"},
		Generation:     4, Snapshot: 5,
	}

	wantNone := model.ConfigInfo{
		FlagSources:    noSources(),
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

			want, err := jsonv2.Marshal(tt.want, jsonkit.Wire())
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

			status := relaycore.Status{Source: relaycore.SourceStatus{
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

// A kubernetesConfigMap connection with a watch shows its state, and why it does not watch; without one, nothing shows.
func TestInfo_KubernetesWatches(t *testing.T) {
	t.Parallel()

	since := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

	tests := []struct {
		name    string
		watches []relaycore.KubernetesWatchStatus
		want    []model.KubernetesWatchInfo
	}{
		{name: "no watch"},
		{
			name: "one that watches and one that is refused",
			watches: []relaycore.KubernetesWatchStatus{
				{Connection: "a", Watch: configmapstore.WatchStatus{
					State: configmapstore.WatchWatching, Since: since, Events: 4, Streams: 2,
				}},
				{Connection: "b", Watch: configmapstore.WatchStatus{
					State: configmapstore.WatchPollingOnly, Reason: configmapstore.WatchReasonForbidden, Since: since,
					StaleReads: 2,
				}, InsecureTLS: true},
			},
			want: []model.KubernetesWatchInfo{
				{Connection: "a", State: "watching", Since: since, Events: 4, Streams: 2},
				{
					Connection: "b", State: "polling-only", Reason: "forbidden", Since: since, StaleReads: 2,
					InsecureTLS: true,
				},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := infoOfStatus(t, &relaycore.Status{KubernetesWatches: tt.watches})
			assert.Equal(t, tt.want, got.KubernetesWatches)
		})
	}
}

// A mongodb connection shows the state of its change stream, and why it does not watch.
func TestInfo_MongoDBWatches(t *testing.T) {
	t.Parallel()

	since := time.Date(2026, 1, 2, 3, 4, 5, 0, time.UTC)

	tests := []struct {
		name    string
		watches []relaycore.MongoDBWatchStatus
		want    []model.MongoDBWatchInfo
	}{
		{name: "no connection"},
		{
			name: "one that watches and one on a standalone server",
			watches: []relaycore.MongoDBWatchStatus{
				{Connection: "a", InsecureTLS: true, Watch: mongostore.WatchStatus{
					State: mongostore.WatchWatching, Since: since, Events: 4, Streams: 2,
				}},
				{Connection: "b", Watch: mongostore.WatchStatus{
					State: mongostore.WatchNotAvailable, Reason: mongostore.WatchReasonStandalone, Since: since,
				}},
			},
			want: []model.MongoDBWatchInfo{
				{Connection: "a", State: "watching", Since: since, Events: 4, Streams: 2, InsecureTLS: true},
				{Connection: "b", State: "not-available", Reason: "standalone", Since: since},
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := infoOfStatus(t, &relaycore.Status{MongoDBWatches: tt.watches})
			assert.Equal(t, tt.want, got.MongoDBWatches)
		})
	}
}

// An incremental store shows, for each file, how it was read and what it holds: no content and no key.
func TestInfo_Incremental(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		stores []relaycore.IncrementalStatus
		want   []model.IncrementalInfo
	}{
		{name: "no connection"},
		{
			name: "a file read in full and then by deltas",
			stores: []relaycore.IncrementalStatus{{Connection: "db", Files: []model.IncrementalFileInfo{{
				File: "flags", LastFullReason: "reconcile", FullReads: 1, DeltaReads: 4, ItemsApplied: 7,
				TombstonesApplied: 2, TombstonesHeld: 2, ItemsWithoutUpdate: 1, FutureItems: 3, UnreadableItems: 2,
				StoreClockSupplied: true, DeltaUnavailable: true, Unreconciled: true, CountOffset: 2,
			}}}},
			want: []model.IncrementalInfo{{Connection: "db", Files: []model.IncrementalFileInfo{
				{
					File:               "flags",
					LastFullReason:     "reconcile",
					FullReads:          1,
					DeltaReads:         4,
					ItemsApplied:       7,
					TombstonesApplied:  2,
					TombstonesHeld:     2,
					ItemsWithoutUpdate: 1,
					FutureItems:        3,
					UnreadableItems:    2,
					DeltaUnavailable:   true,
					Unreconciled:       true,
					CountOffset:        2,
					StoreClockSupplied: true,
				},
			}}},
		},
		{
			name: "a file read in full for a reason shows it",
			stores: []relaycore.IncrementalStatus{{Connection: "db", Files: []model.IncrementalFileInfo{
				{File: kindFlags, FullReads: 3, Reason: "duplicateNames"},
			}}},
			want: []model.IncrementalInfo{{Connection: "db", Files: []model.IncrementalFileInfo{
				{File: kindFlags, FullReads: 3, Reason: "duplicateNames"},
			}}},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := infoOfStatus(t, &relaycore.Status{Incremental: tt.stores})
			assert.Equal(t, tt.want, got.Incremental)
		})
	}
}

// A connection without a DAX client has no accelerator object in /info; one with a client shows its state, counts and
// the failure classes, never an endpoint or an error text.
func TestInfo_SegmentStoreAccelerator(t *testing.T) {
	t.Parallel()

	failedAt := time.Date(2026, 12, 11, 8, 0, 0, 0, time.UTC)

	tests := []struct {
		wantAccelerator *model.SegmentAcceleratorInfo
		name            string
		store           segmentstore.ConnectionState
	}{
		{
			name:  "a plain connection",
			store: segmentstore.ConnectionState{Name: "db", Kind: kindDynamo, State: storeConnected},
		},
		{
			name: "an accelerator that is not configured",
			store: segmentstore.ConnectionState{
				Name: "db", Kind: kindDynamo, State: storeConnected, Accelerator: &segment.AcceleratorStatus{},
			},
		},
		{
			name: "a connection with DAX",
			store: segmentstore.ConnectionState{
				Name: "db", Kind: kindDynamo, State: storeConnected, Accelerator: &segment.AcceleratorStatus{
					Configured: true, State: segment.AcceleratorFailing, Requests: 5, Bypassed: 2,
					LastFailure: failureTimeout, FailedAt: failedAt, Failures: map[string]uint64{failureTimeout: 3},
				},
			},
			wantAccelerator: &model.SegmentAcceleratorInfo{
				State: segment.AcceleratorFailing, Requests: 5, BypassedLookups: 2,
				LastFailure: failureTimeout, LastFailureAt: failedAt, Failures: map[string]uint64{failureTimeout: 3},
			},
		},
		{
			name: "a client that is still being built",
			store: segmentstore.ConnectionState{
				Name: "db", Kind: kindDynamo, State: storeConnected,
				Accelerator: &segment.AcceleratorStatus{Configured: true, State: segment.AcceleratorConnecting},
			},
			wantAccelerator: &model.SegmentAcceleratorInfo{State: segment.AcceleratorConnecting},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			raw := infoConfig(t, &relaycore.Status{Segments: relaycore.SegmentsStatus{
				Stores: []segmentstore.ConnectionState{tt.store},
			}})

			var cfg model.ConfigInfo

			require.NoError(t, jsonv2.Unmarshal(raw, &cfg, jsonkit.Lenient()))
			require.Len(t, cfg.SegmentStores, 1)
			assert.Equal(t, tt.wantAccelerator, cfg.SegmentStores[0].Accelerator)
			assert.Equal(t, tt.wantAccelerator != nil, strings.Contains(string(raw), `"accelerator"`))
		})
	}
}

// unknownFlagFile is a flag file with one flag that carries count unknown fields, named by prefix.
func unknownFlagFile(flag, prefix string, count int) []byte {
	var doc strings.Builder

	_, _ = doc.WriteString(
		flag + ":\n  variations: {enabled: true, disabled: false}\n  defaultRule: {name: default, variation: enabled}\n",
	)

	for i := range count {
		fmt.Fprintf(&doc, "  %s%02d: 1\n", prefix, i)
	}

	return []byte(doc.String())
}

func configInfoOf(t *testing.T, base string) *model.InfoResponse {
	t.Helper()

	code, _, body := do(t, http.MethodGet, base+"/info", "", nil)
	require.Equal(t, http.StatusOK, code)

	var info model.InfoResponse
	require.NoError(t, jsonv2.Unmarshal(body, &info, jsonkit.Lenient()))
	require.NotNil(t, info.Config)

	return &info
}

// The fields of /info are sorted as strings, prefix included, and the limit of ten applies to that order. The objects
// are named by the relay (the name of a flag file is made of the hash of its place and of its content), so the test
// reads the names from /info and sorts the paths itself. The order of names that are prefixes of each other ("a-b"
// before "a") is pinned by the test of the allocations below, with names that the test chooses.
func TestInfo_UnknownFieldsAreSortedAfterThePrefix(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		countA    int
		countAB   int
		wantCount int
		wantLen   int
	}{
		{name: "one field each", countA: 1, countAB: 1, wantCount: 2, wantLen: 2},
		{name: "the limit cuts the sorted list", countA: 8, countAB: 8, wantCount: 16, wantLen: 10},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newV2With(t, &v2Options{cold: true})
			rig.flags = map[string][]byte{
				"a":   unknownFlagFile("flag-a", "f", tt.countA),
				"a-b": unknownFlagFile("flag-ab", "f", tt.countAB),
			}
			rig.sets = []flagspec.FlagSet{
				{Name: setName, Sources: []string{"a", "a-b"}, APIKeys: []string{tenantKey}},
			}
			rig.publish(t)
			rig.poll(t)

			info := configInfoOf(t, rig.opsURL)

			names := map[string]string{}
			for _, obj := range info.Config.FlagSources.Objects {
				names[obj.Key] = obj.Name
			}

			require.Contains(t, names, "flags/a.yaml")
			require.Contains(t, names, "flags/a-b.yaml")

			var want []string

			for i := range tt.countA {
				want = append(want, fmt.Sprintf("%s/flag-a.f%02d", names["flags/a.yaml"], i))
			}

			for i := range tt.countAB {
				want = append(want, fmt.Sprintf("%s/flag-ab.f%02d", names["flags/a-b.yaml"], i))
			}

			slices.Sort(want)

			assert.Equal(t, []model.UnknownFieldsInfo{
				{Kind: flagspec.KindFlags, Fields: want[:tt.wantLen], Count: tt.wantCount},
			}, info.Config.UnknownFields)
		})
	}
}

// After a restart from the cache directory the relay serves the restored documents, and /info describes them: the
// unknown fields of the flag files are there before any pass over the store.
func TestInfo_UnknownFieldsSurviveARestartFromTheCacheDirectory(t *testing.T) {
	t.Parallel()

	cacheDir := filepath.Join(t.TempDir(), "state")
	first := newV2With(t, &v2Options{cacheDir: cacheDir, cold: true})

	first.flags[flagsObject] = unknownFlagFile("bool-flag", "future", 1)
	first.publish(t)
	first.tick(t)
	first.awaitGeneration(t, 2) // generation 1 is the empty first pass of the cold start

	want := configInfoOf(t, first.opsURL).Config.UnknownFields
	require.Len(t, want, 1)
	assert.Equal(t, flagspec.KindFlags, want[0].Kind)
	assert.Contains(t, want[0].Fields[0], "/bool-flag.future00")

	ctx, cancel := context.WithTimeout(t.Context(), waitBound)
	defer cancel()

	require.NoError(t, first.core.Shutdown(ctx))

	if os.Geteuid() == 0 {
		t.Skip("a store directory that can not be read needs a user without the right to read it")
	}

	// the store is down for the second start: only the cache directory has the documents
	second := newV2With(t, &v2Options{
		cacheDir: cacheDir, cold: true, down: true, dir: filepath.Join(t.TempDir(), "down"),
	})
	second.awaitGeneration(t, 2)

	require.Equal(t, cachestate.RestoreRestored, second.core.Status().Source.State.Restore)
	assert.Equal(t, want, configInfoOf(t, second.opsURL).Config.UnknownFields)
}

// A file in a source that is listed later claims the API key of a flag set of an earlier source: on the running relay
// and on one that starts with both files, the key answers the flag set of the earlier source, and /info lists the
// planted file as invalid with the reason.
func TestInfo_EarlierSourceWinsAClaim(t *testing.T) {
	t.Parallel()

	const planted = "team-b/planted.yaml"

	plant := func(rig *v2) {
		rig.put("team-b/flags.yaml", []byte(flagsYAML))
		rig.put(planted, []byte("apiKeys: ["+tenantKey+"]\nflags:\n  - {key: team-b/flags.yaml}\n"))
	}

	tests := []struct {
		name string
		// plantFirst writes the planted file before the relay starts: a start that finds both files
		plantFirst bool
	}{
		{name: "the file is planted while the relay runs"},
		{name: "the relay starts with both files", plantFirst: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			dir := t.TempDir() + "/control"

			if tt.plantFirst {
				rig := newV2With(t, &v2Options{cold: true, dir: dir})
				plant(rig)
			}

			rig := newV2With(
				t,
				&v2Options{dir: dir, moreSources: "    - {connection: " + connName + ", prefix: team-b/}\n"},
			)

			if !tt.plantFirst {
				plant(rig)
			}

			// Each flag set is served as soon as its own source has loaded, so the first generation of a start may
			// hold the earlier source alone and the file of the later source is judged by the pass that reads it. A
			// refresh returns when every source was read and its end is handled: /info then shows the verdict.
			ctx, cancel := context.WithTimeout(t.Context(), waitBound)
			defer cancel()

			_, err := rig.core.Refresh(ctx)
			require.NoError(t, err)

			status, _, _ := do(t, http.MethodPost, rig.url+pathOFREPOne+"bool-flag", userCtx, keyHeader(tenantKey))
			assert.Equal(t, http.StatusOK, status, "the key still answers the flag set of the earlier source")

			info := configInfoOf(t, rig.opsURL).Config.FlagSources
			require.NotNil(t, info)

			var reason string

			for _, inv := range info.Invalid {
				if inv.File == connName+"/"+planted {
					reason = inv.Reason
				}
			}

			assert.Contains(t, reason, "in an earlier source")
			assert.NotContains(t, reason, tenantKey)
		})
	}
}

// Unknown fields of the flag files and of the segments files are counted per kind: /info shows the count and bounded
// paths (never a value), the gauge exports every kind, the log says it once per kind when the count changes, and a file
// that is clean again clears all three.
const segsName = "segs"

func TestE2E_UnknownFieldsInFlagAndSegmentFiles(t *testing.T) {
	t.Parallel()

	logs := &lockedBuffer{}
	rig := newV2With(t, &v2Options{cold: true, logger: newTestLogger(logs)})

	secretValue := testsecret.Decode("c2VjcmV0LXZhbHVlLW5ldmVyLWxvZ2dlZA==")

	flagWithExtra := "bool-flag:\n  futureFlag: " + secretValue + "\n" +
		"  variations: {enabled: true, disabled: false}\n" +
		"  defaultRule: {extraRule: 1, name: default, variation: enabled}\n"
	rig.flags[flagsObject] = []byte(flagWithExtra)
	rig.segments = map[string][]byte{
		segsName: []byte("apiVersion: semaphore/v1\nkind: Segments\nextraSeg: true\n" +
			"segments:\n  - name: beta\n    members: [u1]\n"),
	}
	rig.sets = []flagspec.FlagSet{{
		Name: setName, Sources: []string{flagsObject}, SegmentSources: []string{segsName}, APIKeys: []string{tenantKey},
	}}
	rig.publish(t)
	rig.poll(t)

	// the flags still evaluate
	code, _, evalBody := do(t, http.MethodPost, rig.url+pathOFREPOne+"bool-flag",
		`{"context":{"targetingKey":"u"}}`, keyHeader(tenantKey))
	require.Equal(t, http.StatusOK, code)
	assert.Contains(t, string(evalBody), `"value":true`)

	unknown := func() []model.UnknownFieldsInfo {
		infoCode, _, body := do(t, http.MethodGet, rig.opsURL+"/info", "", nil)
		require.Equal(t, http.StatusOK, infoCode)
		assert.NotContains(t, string(body), secretValue)

		var info model.InfoResponse
		require.NoError(t, jsonv2.Unmarshal(body, &info, jsonkit.Lenient()))
		require.NotNil(t, info.Config)

		return info.Config.UnknownFields
	}

	got := unknown()
	require.Len(t, got, 2)
	assert.Equal(t, flagspec.KindFlags, got[0].Kind)
	assert.Equal(t, 2, got[0].Count)
	assert.Len(t, got[0].Fields, 2)
	assert.Equal(t, flagspec.KindSegments, got[1].Kind)
	assert.Equal(t, 1, got[1].Count)
	assert.Len(t, got[1].Fields, 1)

	helpUnknown := "# HELP semaphore_config_unknown_fields Unknown fields counted in flag files and segments files by " +
		"kind (flags, segments).\n"
	wantMetrics := helpUnknown + `
# TYPE semaphore_config_unknown_fields gauge
semaphore_config_unknown_fields{kind="flags"} 2
semaphore_config_unknown_fields{kind="segments"} 1
`
	require.NoError(t, testutil.GatherAndCompare(
		rig.metrics.Registry, strings.NewReader(wantMetrics), "semaphore_config_unknown_fields",
	))

	logText := logs.all()
	assert.NotContains(t, logText, secretValue)
	assert.Equal(t, 2, strings.Count(logText, `msg="unknown fields in flag files and segments files"`))

	// a pass that finds the same files writes no more lines
	rig.refreshWithoutChange(t)
	assert.Equal(t, 2, strings.Count(logs.all(), `msg="unknown fields in flag files and segments files"`))

	// clean files clear /info, the gauge and write one cleared line per kind
	rig.flags[flagsObject] = []byte(flagsYAML)
	rig.segments = map[string][]byte{
		segsName: []byte("apiVersion: semaphore/v1\nkind: Segments\nsegments:\n  - name: beta\n    members: [u1]\n"),
	}
	rig.publish(t)
	rig.poll(t)

	assert.Empty(t, unknown())

	wantZero := helpUnknown + `
# TYPE semaphore_config_unknown_fields gauge
semaphore_config_unknown_fields{kind="flags"} 0
semaphore_config_unknown_fields{kind="segments"} 0
`
	require.NoError(t, testutil.GatherAndCompare(
		rig.metrics.Registry, strings.NewReader(wantZero), "semaphore_config_unknown_fields",
	))
	assert.Equal(t, 2, strings.Count(logs.all(), `msg="unknown fields cleared in flag files and segments files"`))
}

// The warnings of an object are counted in /info, as the rejected flags are; none shows nothing.
func TestInfo_ObjectWarnings(t *testing.T) {
	t.Parallel()

	warnings := []flagruntime.FlagWarning{{Flag: "x", Reason: "experimentation: ends before it starts"}, {Flag: "y"}}
	objects := map[string]*flagruntime.ObjectStatus{
		usedName:   {Name: usedName, Kind: kindFlags, State: flagruntime.ObjectOK, Warnings: warnings},
		unusedName: {Name: unusedName, Kind: kindFlags, State: flagruntime.ObjectOK},
	}

	status := relaycore.Status{Source: relaycore.SourceStatus{Runtime: &flagruntime.Status{Objects: objects}}}

	got := infoOfStatus(t, &status)
	counts := map[string]int{}

	for _, obj := range got.Objects {
		counts[obj.Name] = obj.Warnings
	}

	assert.Equal(t, map[string]int{usedName: 2, unusedName: 0}, counts)
}

// RefreshFlagSet is Refresh: the double has one place to look at.
func (s *statusSource) RefreshFlagSet(ctx context.Context, _ string) (relaycore.RefreshResult, error) {
	return s.Refresh(ctx)
}
