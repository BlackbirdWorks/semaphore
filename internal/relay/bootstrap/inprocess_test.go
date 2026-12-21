package bootstrap_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
)

const (
	pathInProcess = "server.inProcessEvaluation"
	pathIDs       = pathInProcess + ".maxInlinedSegmentSize.ids"
	pathBytes     = pathInProcess + ".maxInlinedSegmentSize.bytes"
	pathFlag      = pathInProcess + ".maxInlinedFlagBytes"
	pathFlagSet   = pathInProcess + ".maxInlinedFlagSetBytes"
)

// bounds are the four bounds of the setting, zero for one that is not set.
type bounds struct {
	bytes, flag, flagSet int64
	ids                  int
}

// server.inProcessEvaluation is a boolean, or an object with the bounds of the segments written into the rules.
func TestParse_InProcessEvaluation(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		doc          string
		wantErr      string
		wantEnabled  bool
		wantIDs      int
		wantBytes    int64
		wantFlagSize int64
		wantSetSize  int64
	}{
		{name: "absent", doc: settingsBase},
		{name: "enabled", doc: settingsBase + "server:\n  inProcessEvaluation: true\n", wantEnabled: true},
		{name: "false", doc: settingsBase + "server:\n  inProcessEvaluation: false\n"},
		{
			name: "an object with the bounds",
			doc: settingsBase + "server:\n  inProcessEvaluation:\n    enabled: true\n" +
				"    maxInlinedSegmentSize: {ids: 2000, bytes: 128KiB}\n    maxInlinedFlagBytes: 512KiB\n",
			wantEnabled: true, wantIDs: 2000, wantBytes: 128 << 10, wantFlagSize: 512 << 10,
		},
		{
			name: "the same object as JSON",
			doc: settingsBase +
				`server: {"inProcessEvaluation": {"enabled": true, "maxInlinedSegmentSize": {"ids": 5}}}` + "\n",
			wantEnabled: true, wantIDs: 5,
		},
		{
			name: "the ceilings are allowed",
			doc: settingsBase + "server:\n  inProcessEvaluation:\n    enabled: true\n" +
				"    maxInlinedSegmentSize: {ids: 10000, bytes: 1MiB}\n    maxInlinedFlagBytes: 4MiB\n",
			wantEnabled: true, wantIDs: 10000, wantBytes: 1 << 20, wantFlagSize: 4 << 20,
		},
		{
			name: "the flag set bound and its ceiling",
			doc: settingsBase + "server:\n  inProcessEvaluation:\n    enabled: true\n" +
				"    maxInlinedFlagSetBytes: 64MiB\n",
			wantEnabled: true, wantSetSize: 64 << 20,
		},
		{
			name:    "a bound without enabled leaves the route off",
			doc:     settingsBase + "server:\n  inProcessEvaluation:\n    maxInlinedSegmentSize: {ids: 5}\n",
			wantIDs: 5,
		},
		{name: "a string", doc: settingsBase + "server:\n  inProcessEvaluation: yes please\n", wantErr: pathInProcess},
		{name: "a number", doc: settingsBase + "server:\n  inProcessEvaluation: 1\n", wantErr: pathInProcess},
		{name: "a sequence", doc: settingsBase + "server:\n  inProcessEvaluation: [true]\n", wantErr: pathInProcess},
		{
			name:    "an unknown bound",
			doc:     settingsBase + "server:\n  inProcessEvaluation: {enabled: true, maxSize: 5}\n",
			wantErr: pathInProcess + ".maxSize",
		},
		{
			name:    "zero ids",
			doc:     settingsBase + "server:\n  inProcessEvaluation: {maxInlinedSegmentSize: {ids: 0}}\n",
			wantErr: pathIDs,
		},
		{
			name:    "negative ids",
			doc:     settingsBase + "server:\n  inProcessEvaluation: {maxInlinedSegmentSize: {ids: -1}}\n",
			wantErr: pathIDs,
		},
		{
			name:    "ids above the ceiling",
			doc:     settingsBase + "server:\n  inProcessEvaluation: {maxInlinedSegmentSize: {ids: 10001}}\n",
			wantErr: pathIDs,
		},
		{
			name:    "bytes of zero",
			doc:     settingsBase + "server:\n  inProcessEvaluation: {maxInlinedSegmentSize: {bytes: 0B}}\n",
			wantErr: pathBytes,
		},
		{
			name:    "bytes above the ceiling",
			doc:     settingsBase + "server:\n  inProcessEvaluation: {maxInlinedSegmentSize: {bytes: 2MiB}}\n",
			wantErr: pathBytes,
		},
		{
			name:    "bytes as a bare number",
			doc:     settingsBase + "server:\n  inProcessEvaluation: {maxInlinedSegmentSize: {bytes: 100}}\n",
			wantErr: pathBytes,
		},
		{
			name:    "flag bytes of zero",
			doc:     settingsBase + "server:\n  inProcessEvaluation: {maxInlinedFlagBytes: 0B}\n",
			wantErr: pathFlag,
		},
		{
			name:    "flag set bytes of zero",
			doc:     settingsBase + "server:\n  inProcessEvaluation: {maxInlinedFlagSetBytes: 0B}\n",
			wantErr: pathFlagSet,
		},
		{
			name:    "flag set bytes above the ceiling",
			doc:     settingsBase + "server:\n  inProcessEvaluation: {maxInlinedFlagSetBytes: 65MiB}\n",
			wantErr: pathFlagSet,
		},
		{
			name:    "enabled that is not a boolean",
			doc:     settingsBase + "server:\n  inProcessEvaluation: {enabled: [1]}\n",
			wantErr: pathInProcess,
		},
		{
			name:    "a segment size that is a number",
			doc:     settingsBase + "server:\n  inProcessEvaluation: {maxInlinedSegmentSize: 5}\n",
			wantErr: pathInProcess + ".maxInlinedSegmentSize",
		},
		{
			name:    "ids that are text",
			doc:     settingsBase + "server:\n  inProcessEvaluation: {maxInlinedSegmentSize: {ids: many}}\n",
			wantErr: pathIDs,
		},
		{
			name:    "an unknown key of the segment size",
			doc:     settingsBase + "server:\n  inProcessEvaluation: {maxInlinedSegmentSize: {count: 5}}\n",
			wantErr: pathInProcess + ".maxInlinedSegmentSize.count",
		},
		{
			name:    "flag set bytes as a bare number",
			doc:     settingsBase + "server:\n  inProcessEvaluation: {maxInlinedFlagSetBytes: 100}\n",
			wantErr: pathFlagSet,
		},
		{
			name:    "flag bytes above the ceiling",
			doc:     settingsBase + "server:\n  inProcessEvaluation: {maxInlinedFlagBytes: 5MiB}\n",
			wantErr: pathFlag,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(tt.doc), nil, options(nil, nil, false))
			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)

			setting := cfg.Server.InProcessEvaluation
			assert.Equal(t, tt.wantEnabled, setting.Enabled)

			want := bounds{ids: tt.wantIDs, bytes: tt.wantBytes, flag: tt.wantFlagSize, flagSet: tt.wantSetSize}
			assert.Equal(t, want, boundsOf(setting))
		})
	}
}

// boundsOf reads the four bounds of the setting.
func boundsOf(setting bootstrap.InProcess) bounds {
	var out bounds

	if size := setting.MaxInlinedSegmentSize; size != nil {
		if size.IDs != nil {
			out.ids = *size.IDs
		}

		if size.Bytes != nil {
			out.bytes = int64(*size.Bytes)
		}
	}

	if setting.MaxInlinedFlagBytes != nil {
		out.flag = int64(*setting.MaxInlinedFlagBytes)
	}

	if setting.MaxInlinedFlagSetBytes != nil {
		out.flagSet = int64(*setting.MaxInlinedFlagSetBytes)
	}

	return out
}
