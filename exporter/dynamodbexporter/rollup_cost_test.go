package dynamodbexporter_test

import (
	"context"
	"fmt"
	"strconv"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/dynamodbexporter"
	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
	"github.com/blackbirdworks/semaphore/testhelpers/ddbglobal"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// poisoning fails the first query of the fold of the buckets it names, with the code of the bucket.
type poisoning struct {
	*ddbglobal.Client

	codes map[string]string
}

// idleRelay is a relay with the roll-up on that counted once, in a flag set that then went idle for days: every
// bucket in the horizon is empty, and the first round has folded each one for the pass that is due.
func idleRelay(t *testing.T) (*world, *relay) {
	t.Helper()

	w := newWorld()
	r := w.relayOn(t, w.table.Region(eastRegion))
	r.exp.Roller = w.roller(t, w.table.Region(eastRegion))

	w.count(t, r, flagA, 1)
	w.table.Advance(72 * time.Hour)
	r.tick(w.table.Now())

	return w, r
}

// rounds runs n rounds of the roll-up loop, five minutes apart.
func (w *world) rounds(r *relay, n int) {
	for range n {
		w.table.Advance(dynamodbexporter.RollUpInterval)
		r.roll(w.table.Now())
	}
}

// passSum adds the pass of every marker the model holds in a region: a marker that advances raises it.
func passSum(w *world, region string) int {
	sum := 0

	for _, held := range w.table.Items(region) {
		//nolint:errcheck // optional type assertion in test fake or helper
		sortKey, _ := held["sk"].(*types.AttributeValueMemberS)
		//nolint:errcheck // optional type assertion in test fake or helper
		pass, _ := held["pass"].(*types.AttributeValueMemberN)

		if sortKey == nil || pass == nil || sortKey.Value != dynamoschema.MarkerSK {
			continue
		}

		number, err := strconv.Atoi(pass.Value)
		if err == nil {
			sum += number
		}
	}

	return sum
}

// The marker of an empty bucket is alive at the next rounds: over three hours of rounds an idle flag set is folded
// once for each pass that falls due, not once for each round. Each hourly bucket has four passes and each daily one
// four, and in three hours at most three hourly and one daily bucket cross each of the thresholds.
func TestExporter_RollUpDuty_EmptyBucketsAreFoldedOncePerPass(t *testing.T) {
	t.Parallel()

	w, r := idleRelay(t)
	before := r.exp.Stats()
	passesBefore := passSum(w, eastRegion)

	w.rounds(r, 36)

	after := r.exp.Stats()
	crossings := 4 * (3 + 1)

	assert.Greater(
		t,
		passSum(w, eastRegion),
		passesBefore,
		"the marker of an empty bucket that crossed a pass advanced",
	)
	assert.Positive(t, after.RollUpPasses-before.RollUpPasses, "at least one empty bucket was folded")

	assert.LessOrEqual(t, after.RollUpPasses-before.RollUpPasses, crossings, "one fold for each pass that fell due")
	assert.Zero(t, after.RollUpFailed)
	assert.Equal(t, 36, after.RollUpRounds-before.RollUpRounds)
}

// A relay asks for the marker of a bucket only when a pass is due that it has not seen covered: over a simulated day
// of rounds the marker keys asked for are a few for each bucket that crossed a pass threshold, not fifty each round.
func TestExporter_RollUpDuty_MarkerReadsOverADay(t *testing.T) {
	t.Parallel()

	w, r := idleRelay(t)
	before := r.exp.Stats()

	w.rounds(r, 24*12)

	asked := r.exp.Stats().RollUpMarkerReads - before.RollUpMarkerReads
	perHour := float64(asked) / 24

	t.Logf("marker keys asked in a day: %d (%.1f an hour)", asked, perHour)

	// 24 hourly buckets cross four thresholds, the daily buckets one or two: well under 8 an hour, and under a tenth
	// of the 50 keys a round that asked every time
	assert.LessOrEqual(t, perHour, 8.0, "keys an hour")
	assert.Less(t, asked, 24*12*50/10)
}

func (p poisoning) Query(
	ctx context.Context, input *dynamodb.QueryInput, opts ...func(*dynamodb.Options),
) (*dynamodb.QueryOutput, error) {
	//nolint:errcheck // optional type assertion in test fake or helper
	partition, _ := input.ExpressionAttributeValues[":p"].(*types.AttributeValueMemberS)
	if partition != nil {
		if code, bad := p.codes[partition.Value]; bad {
			return nil, &smithy.GenericAPIError{Code: code, Message: modelMessage}
		}
	}

	out, err := p.Client.Query(ctx, input, opts...)
	if err != nil {
		return nil, fmt.Errorf("query: %w", err)
	}

	return out, nil
}

// One bucket that always fails does not stop the newer ones, and each class of failure is logged once, however many
// buckets and rounds fail with it.
func TestExporter_RollUpDuty_PoisonBucketsDoNotStarveNewerOnes(t *testing.T) {
	t.Parallel()

	w := newWorld()
	logger, logs := slogutil.NewObserver(-8)
	ctx := logctx.With(t.Context(), logger)

	r := w.relayOn(t, w.table.Region(eastRegion))
	now := hourOfStart().Add(72 * time.Hour)
	oldest := now.Add(-40 * time.Hour).Truncate(time.Hour)
	second := oldest.Add(time.Hour)

	r.exp.Roller = w.roller(t, poisoning{Client: w.table.Region(eastRegion), codes: map[string]string{
		dynamoschema.AggHourPK(globalSet, oldest): accessDenied,
		dynamoschema.AggHourPK(globalSet, second): "ThrottlingException",
	}})

	require.NoError(t, r.exp.Export(ctx, []exporter.ExportableEvent{w.record(flagA, 1)}))
	w.table.Advance(72 * time.Hour)

	// rounds 11 minutes apart: the poisoned buckets fail in the first two, back off in the third, fail in the fourth
	failed := make([]int, 0, 4)

	for range 4 {
		r.roll(w.table.Now())

		failed = append(failed, r.exp.Stats().RollUpFailed)

		w.table.Advance(dynamoschema.ClaimLife + time.Minute)
	}

	stats := r.exp.Stats()
	assert.Positive(t, stats.RollUpPasses, "the buckets after the poisoned ones were folded")
	assert.Equal(t, []int{2, 4, 4, 6}, failed, "both poisoned buckets fail, back off for 10 and then 20 minutes")
	assert.Equal(
		t,
		2,
		logs.FilterMessageSnippet("could not roll up").Len(),
		"one line for each class, not each bucket or round",
	)

	newest := now.Add(-dynamoschema.FirstPassAge - time.Hour).Truncate(time.Hour)
	assert.True(t, markerAt(t, r.exp.Roller, store.Hour, newest).Found, "a newer bucket has its marker")
	assert.False(t, markerAt(t, r.exp.Roller, store.Hour, oldest).Found, "the poisoned one has none")
}
