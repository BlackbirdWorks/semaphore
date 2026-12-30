package adaptermetric_test

import (
	"strings"
	"testing"

	"github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/adaptermetric"
	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
)

// Two exporters on one connection keep a series each, so that one that fails does not read as passed.
func TestConnectionChecks_Record(t *testing.T) {
	t.Parallel()

	result := func(exporter string, verdict connectcheck.Verdict) connectcheck.Result {
		return connectcheck.Result{Name: "q", Kind: "sqs", Use: "exporter", Exporter: exporter, Result: verdict}
	}

	tests := []struct {
		name    string
		want    string
		results []connectcheck.Result
	}{
		{
			name: "two exporters on one connection",
			results: []connectcheck.Result{
				result("a", connectcheck.Verdict("passed")), result("b", connectcheck.Verdict("failed")),
			},
			want: `semaphore_connection_check{connection="q",exporter="a",kind="sqs",result="passed",use="exporter"} 1
semaphore_connection_check{connection="q",exporter="b",kind="sqs",result="failed",use="exporter"} 1
`,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			reg := prometheus.NewRegistry()
			checks, err := adaptermetric.NewConnectionChecks(reg)
			require.NoError(t, err)

			for i := range tt.results {
				checks.Record(&tt.results[i])
			}

			header := "# HELP semaphore_connection_check Result of the check of a connection at the start of the " +
				"relay, 1 for its result (passed, failed, skipped); the check runs once and never changes readiness.\n" +
				"# TYPE semaphore_connection_check gauge\n"
			assert.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(header+tt.want)))
		})
	}
}
