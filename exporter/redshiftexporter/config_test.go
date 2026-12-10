package redshiftexporter_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/redshiftexporter"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

// step is one export of TestExporter_Export_DefaultConfig, run with its own environment.
type step struct {
	env     map[string]string
	wantErr string
}

// TestExporter_Export_DefaultConfig pins where the AWS configuration comes from: a configuration that is given (the
// relay proxy passes the one of the connection factory) is used as it is and the default chain is not read; without
// one, a library user keeps the default chain, and a chain that fails is read again by the next export.
// The AWS SDK reads the process environment: the cases cannot run in parallel.
func TestExporter_Export_DefaultConfig(t *testing.T) {
	empty := filepath.Join(t.TempDir(), "empty")
	require.NoError(t, os.WriteFile(empty, nil, 0o600))

	events := []exporter.ExportableEvent{newFeatureEvent(0)}
	chain := func(endpoint string) map[string]string {
		return map[string]string{
			"AWS_ENDPOINT_URL":      endpoint,
			"AWS_REGION":            "us-west-2",
			"AWS_ACCESS_KEY_ID":     testsecret.Decode("QUtJREVOVg=="),
			"AWS_SECRET_ACCESS_KEY": testsecret.Decode("c2VjcmV0"),
			"AWS_PROFILE":           "",
		}
	}

	tests := []struct {
		steps     func(chainURL string) []step
		name      string
		wantCalls []string
		wantOther int
		given     bool
	}{
		{
			name:  "the default chain is used without a configuration",
			steps: func(chainURL string) []step { return []step{{env: chain(chainURL)}} },
			wantCalls: []string{
				targetBatch + " AKIDENV us-west-2",
				targetDescribe + " AKIDENV us-west-2",
			},
		},
		{
			name: "a given configuration is used as it is", given: true,
			steps:     func(chainURL string) []step { return []step{{env: chain(chainURL)}} },
			wantCalls: []string{},
			wantOther: 2,
		},
		{
			name: "a chain that fails is read again by the next export",
			steps: func(chainURL string) []step {
				return []step{
					{
						env:     map[string]string{"AWS_PROFILE": "goff-redshift-exporter-missing-profile"},
						wantErr: "redshift exporter: impossible to load AWS config",
					},
					{env: chain(chainURL)},
				}
			},
			wantCalls: []string{
				targetBatch + " AKIDENV us-west-2",
				targetDescribe + " AKIDENV us-west-2",
			},
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Setenv("AWS_CONFIG_FILE", empty)
			t.Setenv("AWS_SHARED_CREDENTIALS_FILE", empty)
			t.Setenv("AWS_EC2_METADATA_DISABLED", "true")

			chainFake := newFakeRedshift(t, &behaviour{})
			givenFake := newFakeRedshift(t, &behaviour{})

			exp := &redshiftexporter.Exporter{
				ClusterIdentifier: fixtures.MyCluster, Database: fixtures.DatabaseAnalytics,
				PollInterval: shortPoll,
			}
			if tt.given {
				exp = clusterSettings().exporter(givenFake.url)
			}

			for _, current := range tt.steps(chainFake.url) {
				for key, value := range current.env {
					t.Setenv(key, value)
				}

				err := exp.Export(logctx.With(t.Context(), nopLogger()), events)

				if current.wantErr != "" {
					require.ErrorContains(t, err, current.wantErr)

					continue
				}

				require.NoError(t, err)
			}

			assert.Equal(t, tt.wantCalls, signatures(chainFake.calls()))
			assert.Len(t, givenFake.calls(), tt.wantOther)
		})
	}
}

// signatures lists the calls with the key and the region that signed them.
func signatures(calls []*call) []string {
	out := make([]string, 0, len(calls))

	for _, c := range calls {
		out = append(out, c.Target+" "+c.KeyID+" "+c.Region)
	}

	return out
}
