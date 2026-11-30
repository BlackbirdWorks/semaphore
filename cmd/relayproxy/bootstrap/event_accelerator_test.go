package bootstrap_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/bootstrap"
)

const (
	accelPlane = "version: 2\nconnections:\n" +
		"  s3c: {type: s3, region: r, bucket: b}\n" +
		"  events: {type: sqs, region: r, queueUrl: \"https://sqs.r.amazonaws.com/1/manifest-events\"}\n" +
		"  noqueue: {type: sqs, region: r}\n  disk: {type: file, path: /srv/control}\n"
	acceleratorPath = "controlPlane.manifest.eventAccelerator"
)

func accelDoc(conn, accelerator string) string {
	return accelPlane + "controlPlane:\n  connection: " + conn + "\n  manifest: {key: m.yaml" + accelerator + "}\n"
}

func TestParse_EventAccelerator(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		doc          string
		wantErr      error
		wantPath     string
		wantOn       bool
		wantInterval time.Duration
	}{
		{name: "absent: off", doc: accelDoc("s3c", "")},
		{
			name:   "a queue connection turns it on with the default window",
			wantOn: true,
			doc: accelDoc(
				"s3c",
				", eventAccelerator: {connection: events}",
			),
			wantInterval: bootstrap.DefaultAcceleratorInterval,
		},
		{
			name: "an interval", wantOn: true, wantInterval: 30 * time.Second,
			doc: accelDoc("s3c", ", eventAccelerator: {connection: events, minInterval: 30s}"),
		},
		{
			name: "the shortest interval", wantOn: true, wantInterval: time.Second,
			doc: accelDoc("s3c", ", eventAccelerator: {connection: events, minInterval: 1s}"),
		},
		{
			name:     "an interval below one second",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: acceleratorPath + ".minInterval",
			doc:      accelDoc("s3c", ", eventAccelerator: {connection: events, minInterval: 500ms}"),
		},
		{
			name:     "an interval above one hour",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: acceleratorPath + ".minInterval",
			doc:      accelDoc("s3c", ", eventAccelerator: {connection: events, minInterval: 2h}"),
		},
		{
			name: "no connection", wantErr: bootstrap.ErrMissingValue, wantPath: acceleratorPath + ".connection",
			doc: accelDoc("s3c", ", eventAccelerator: {minInterval: 5s}"),
		},
		{
			name:     "a connection that is not defined",
			wantErr:  bootstrap.ErrDanglingReference,
			wantPath: acceleratorPath + ".connection",
			doc:      accelDoc("s3c", ", eventAccelerator: {connection: nowhere}"),
		},
		{
			name: "a connection that is not a queue", wantErr: bootstrap.ErrWrongConnectionType,
			wantPath: acceleratorPath + ".connection", doc: accelDoc("s3c", ", eventAccelerator: {connection: s3c}"),
		},
		{
			name:     "a queue connection without a queue URL",
			wantErr:  bootstrap.ErrMissingValue,
			wantPath: acceleratorPath + ".connection",
			doc:      accelDoc("s3c", ", eventAccelerator: {connection: noqueue}"),
		},
		{
			name:     "a control plane that is not an s3 bucket",
			wantErr:  bootstrap.ErrInvalidValue,
			wantPath: acceleratorPath,
			doc:      accelDoc("disk", ", eventAccelerator: {connection: events}"),
		},
		{
			name: "an unknown key", wantErr: bootstrap.ErrUnknownKey,
			doc: accelDoc("s3c", ", eventAccelerator: {connection: events, queueUrl: x}"),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(tt.doc), nil, options(nil, nil, false))
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				require.ErrorContains(t, err, tt.wantPath)

				return
			}

			require.NoError(t, err)

			accelerator := cfg.ControlPlane.Manifest.Accelerator
			assert.Equal(t, tt.wantOn, accelerator != nil)

			if tt.wantOn {
				assert.Equal(t, tt.wantInterval, time.Duration(*accelerator.MinInterval))
				assert.Equal(t, "events", accelerator.Connection)
			}
		})
	}
}
