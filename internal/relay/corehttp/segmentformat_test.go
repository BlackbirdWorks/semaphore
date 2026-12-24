package corehttp_test

import (
	"testing"
	"time"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
)

func TestSegmentCollector_UnsupportedFormat(t *testing.T) {
	t.Parallel()

	const connStaff = "staff"

	src := fixedStatus{status: &relaycore.Status{Segments: relaycore.SegmentsStatus{
		Bindings: segmentruntime.BindingsStatus{
			UnsupportedFormat: []segmentruntime.ConnectionFormatCount{
				{Connection: staleConnectionName, Unsupported: 2},
				{Connection: connStaff, Unsupported: 0},
			},
		},
	}}}

	reg := prometheus.NewPedanticRegistry()
	require.NoError(t, reg.Register(corehttp.NewSegmentCollector(src)))

	families, err := reg.Gather()
	require.NoError(t, err)

	got := map[string]float64{}

	for _, fam := range families {
		if fam.GetName() != "semaphore_segment_unsupported_format" {
			continue
		}

		for _, metric := range fam.GetMetric() {
			got[metric.GetLabel()[0].GetValue()] = metric.GetGauge().GetValue()
		}
	}

	assert.Equal(t, map[string]float64{staleConnectionName: 2, connStaff: 0}, got)
}

func TestInfo_SegmentFormatAndLookups(t *testing.T) {
	t.Parallel()

	const (
		flagSetName   = "fs-a"
		normalizeNone = "none"
	)

	updated := time.Date(2026, 12, 9, 14, 0, 0, 0, time.UTC)
	status := &relaycore.Status{
		Source: relaycore.SourceStatus{
			Runtime: &flagruntime.Status{
				FlagSets: map[string]*flagruntime.FlagSetStatus{
					flagSetName: {
						Name:     flagSetName,
						State:    flagruntime.StateServing,
						Segments: &flagruntime.SegmentCounts{Dynamic: 2},
					},
				},
			},
		},
		Segments: relaycore.SegmentsStatus{
			Sets: map[string]relaycore.SegmentSetHealth{
				flagSetName: {
					Healthy: 1, StoreError: 1,
					Snapshots: map[string]segmentruntime.SnapshotStatus{
						"snap-bad": {
							SDK: segmentruntime.SDKMetaStatus{
								Format: "2", FormatUnsupported: true,
							},
						},
					},
					Lookups: map[string]relaycore.SegmentLookupState{
						"lookup-bare": {Breaker: "closed"},
						"lookup-meta": {
							VersionSource: segmentruntime.VersionFromSDK,
							Breaker:       "closed",
							SDK: segmentruntime.SDKMetaStatus{
								Version: 5, UpdatedAt: updated, Format: "1",
								Mismatches: []segmentruntime.SettingMismatch{
									{Field: "normalize", Writer: "trimLower", Relay: normalizeNone},
								},
							},
						},
					},
				},
			},
		},
	}

	info := infoOfStatus(t, status)
	require.Len(t, info.FlagSets, 1)
	states := info.FlagSets[0].Segments.DynamicStates
	require.NotNil(t, states)

	assert.Equal(t, []model.SegmentVersionInfo{
		{
			Name: "snap-bad",
			SDK: model.SegmentSDKMetaInfo{
				Format: "2", FormatUnsupported: true,
			},
		},
	}, states.Snapshots)

	assert.Equal(t, []model.SegmentVersionInfo{
		{
			Name: "lookup-meta", VersionSource: "sdk",
			SDK: model.SegmentSDKMetaInfo{
				Version: 5, UpdatedAt: updated, Format: "1",
				Mismatches: []model.SegmentSettingMismatch{
					{Field: "normalize", Writer: "trimLower", Relay: normalizeNone},
				},
			},
		},
	}, states.Lookups)
}
