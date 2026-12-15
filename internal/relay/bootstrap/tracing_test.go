package bootstrap_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/bootstrap"
)

// observability.tracing.trustCaller is off unless the file turns it on, and it is a boolean.
func TestTracing_TrustCaller(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		doc     string
		wantErr string
		want    bool
	}{
		{name: "left out", doc: "version: 2\n"},
		{name: "disabled", doc: "version: 2\nobservability: {tracing: {trustCaller: false}}\n"},
		{name: "on", doc: "version: 2\nobservability: {tracing: {trustCaller: true}}\n", want: true},
		{
			name:    "a string",
			doc:     "version: 2\nobservability: {tracing: {trustCaller: \"yes\"}}\n",
			wantErr: "observability.tracing.trustCaller (line 2): invalid value: expected a boolean",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			cfg, err := bootstrap.Parse([]byte(tt.doc), nil, bootstrap.LoadOptions{})
			if tt.wantErr != "" {
				require.EqualError(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, tt.want, cfg.Observability.Tracing.TrustCaller)
		})
	}
}
