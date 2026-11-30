package metric_test

import (
	"strings"
	"testing"
	"time"

	prom "github.com/prometheus/client_golang/prometheus"
	"github.com/prometheus/client_golang/prometheus/testutil"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/directsource"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/metric"
)

func TestDirect_Collect(t *testing.T) {
	t.Parallel()

	status := directsource.Status{
		Rounds: 5, Failures: 2, FlagSets: 3, Flags: 7, LastRound: time.Unix(1700000000, 0),
		Invalid: []directsource.Problem{{File: "src/a.yaml", Reason: "x"}},
	}

	reg := prom.NewRegistry()
	_, err := metric.NewDirect(reg, func() directsource.Status { return status })
	require.NoError(t, err)

	want := `
# HELP semaphore_direct_flag_sets Flag sets of the computed manifest.
# TYPE semaphore_direct_flag_sets gauge
semaphore_direct_flag_sets 3
# HELP semaphore_direct_flags Flags of the flag files of the computed manifest.
# TYPE semaphore_direct_flags gauge
semaphore_direct_flags 7
# HELP semaphore_direct_invalid_files Flag set files that cannot be served as they are now; the files and reasons are in /info.
# TYPE semaphore_direct_invalid_files gauge
semaphore_direct_invalid_files 1
# HELP semaphore_direct_last_round_timestamp_seconds Unix time of the last successful round; 0 when there was none.
# TYPE semaphore_direct_last_round_timestamp_seconds gauge
semaphore_direct_last_round_timestamp_seconds 1.7e+09
# HELP semaphore_direct_round_failures_total Rounds that failed as a whole (a list or a read failed): the previous generation stays.
# TYPE semaphore_direct_round_failures_total counter
semaphore_direct_round_failures_total 2
# HELP semaphore_direct_rounds_total Rounds of the direct source: one list per source and the reads of the changed objects.
# TYPE semaphore_direct_rounds_total counter
semaphore_direct_rounds_total 5
`
	require.NoError(t, testutil.GatherAndCompare(reg, strings.NewReader(want)))
}
