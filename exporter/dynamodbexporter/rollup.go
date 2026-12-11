package dynamodbexporter

import (
	"cmp"
	"context"
	"crypto/rand"
	"fmt"
	"log/slog"
	"maps"
	"math/big"
	"slices"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/poller"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/dynamodbstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/dynamoschema"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

const (
	// rollUpOperation is the operation of the root span of one background pass that folds buckets.
	rollUpOperation = "rollup"
	// RollUpInterval is the time between rounds of the roll-up loop of a relay (see [Exporter.rollRound]), before the
	// random spread ([Exporter.Jitter]) that keeps the relays of a fleet from looking at the table in the same second.
	RollUpInterval = 5 * time.Minute
	// rollUpSpread is the part of the interval that the spread moves a round by, either way.
	rollUpSpread = 0.5
	// claimKeep is how long after its end a claim item stays in the table (the table's expiry removes it).
	claimKeep = time.Hour
)

// Roller is what the exporter needs of the roll-up of closed buckets: [dynamodbstore.Roller] is one. A nil Roller
// turns the roll-up of the exporter off.
type Roller interface {
	Marker(
		ctx context.Context, flagSet string, res store.Granularity, start time.Time,
	) (dynamodbstore.Marker, error)
	Markers(ctx context.Context, refs []dynamodbstore.BucketRef) ([]dynamodbstore.Marker, error)
	RollUp(ctx context.Context, opts *dynamodbstore.RollUpOptions) (dynamodbstore.RollUpReport, error)
}

// know notes that this exporter counted in the flag set: the roll-up looks at its closed buckets.
func (l *ledger) know(set string) {
	if l.sets == nil {
		l.sets = map[string]struct{}{}
	}

	l.sets[set] = struct{}{}
}

// knownSets is the flag sets this exporter counted in since it started, sorted.
func (e *Exporter) knownSets() []string {
	e.ledgerMu.Lock()
	defer e.ledgerMu.Unlock()

	return slices.Sorted(maps.Keys(e.ledger.sets))
}

// startRollUp starts the background loop of the roll-up: a loop of its own, so that a long fold cannot delay the writes
// of this relay. Called with the lock of the exporter held, by [Exporter.startRetry], and ended with the same context.
// A pass that panics is logged and the loop goes on ([poller.Run]).
func (e *Exporter) startRollUp(ctx context.Context) {
	if e.Roller == nil {
		return
	}

	cfg := &poller.Config{
		Interval: RollUpInterval, Spread: rollUpSpread, StartSpread: RollUpInterval, Ticks: e.RollUpTicks,
		Rand: func() float64 { return float64(e.jitter()) / float64(RollUpInterval) },
	}

	go func() {
		err := poller.Run(ctx, cfg, e.rollRound)
		if poller.Refused(err) {
			logctx.Component(logctx.From(ctx), componentExporter).LogAttrs(ctx, slog.LevelError,
				"the usage exporter could not start its background roll-up", slogkit.Err(err))
		}
	}()
}

// jitter is a random part of the roll-up loop: the injected source, or a random one, between zero and [RollUpInterval].
func (e *Exporter) jitter() time.Duration {
	if e.Jitter != nil {
		return min(max(e.Jitter(RollUpInterval), 0), RollUpInterval)
	}

	n, err := rand.Int(rand.Reader, big.NewInt(int64(RollUpInterval)))
	if err != nil {
		return 0
	}

	return time.Duration(n.Int64())
}

// dueBuckets are the hourly and daily buckets of the flag set that a round looks at: those that ended after
// now - [dynamoschema.RollUpHorizon] and at least until the first pass is due.
func dueBuckets(set string, now time.Time) []dynamodbstore.BucketRef {
	var refs []dynamodbstore.BucketRef

	oldestEnd := now.Add(-dynamoschema.RollUpHorizon)
	newestEnd := now.Add(-dynamoschema.FirstPassAge)

	for _, res := range []store.Granularity{store.Hour, store.Day} {
		step := res.Step()

		for start := oldestEnd.UTC().Truncate(step); !start.Add(step).After(newestEnd); start = start.Add(step) {
			if start.Add(step).Before(oldestEnd) {
				continue
			}

			refs = append(refs, dynamodbstore.BucketRef{FlagSet: set, Kind: res, Start: start})
		}
	}

	return refs
}

// rollRound is one round of the roll-up: for every flag set this exporter knows it reads the markers of the buckets
// that are due ([dueBuckets]) in batches, and folds each bucket whose marker does not cover the pass that is due now
// ([dynamoschema.PassDue]). Which buckets are looked at depends on the time only, never on what this relay counted,
// so a fleet that was replaced since the buckets were counted still folds them. It makes a root span of its own, and
// only when there is a flag set. The fold has no bound of its own, but each call keeps the request timeout of the
// connection.
func (e *Exporter) rollRound(ctx context.Context) error {
	defer e.rollCount(func(s *Stats) { s.RollUpRounds++ })

	sets := e.knownSets()
	if len(sets) == 0 {
		return nil
	}

	ctx, span := e.Tracing.Background(ctx, tracing.ComponentExporter, rollUpOperation)
	defer span.End()

	now := e.clockNow()

	var failure error

	for _, set := range sets {
		if ctx.Err() != nil {
			return nil
		}

		err := e.rollSet(ctx, set, now)
		if err != nil && ctx.Err() == nil {
			failure = err
		}
	}

	e.noteRollUp(ctx, failure)

	return nil
}

// rollSet makes the passes of one flag set that are due.
func (e *Exporter) rollSet(ctx context.Context, set string, now time.Time) error {
	refs := dueBuckets(set, now)

	markers, err := e.Roller.Markers(ctx, refs)
	if err != nil {
		e.rollCount(func(s *Stats) { s.RollUpFailed++ })

		return fmt.Errorf("roll-up markers: %w", err)
	}

	for i, ref := range refs {
		if ctx.Err() != nil {
			return fmt.Errorf("roll-up: %w", ctx.Err())
		}

		due := dynamoschema.PassDue(bucketEnd(itemKey{start: ref.Start.Unix(), day: ref.Kind == store.Day}), now)
		if due == 0 || (markers[i].Found && markers[i].Pass >= int64(due)) {
			if due > 0 {
				e.rollCount(func(s *Stats) { s.RollUpSkippedMarker++ })
			}

			continue
		}

		err = e.rollOne(ctx, ref, now)
		if err != nil {
			// the class of failure is the same for the other buckets (a missing permission, a table that is down): the
			// next round tries again
			return err
		}
	}

	return nil
}

// rollOne takes the claim of one bucket and folds it.
func (e *Exporter) rollOne(ctx context.Context, ref dynamodbstore.BucketRef, now time.Time) error {
	taken, err := e.claim(ctx, ref, now)
	if err != nil {
		e.rollCount(func(s *Stats) { s.RollUpFailed++ })

		return fmt.Errorf("roll-up claim: %w", err)
	}

	if !taken {
		e.rollCount(func(s *Stats) { s.RollUpSkippedClaim++ })

		return nil
	}

	_, err = e.Roller.RollUp(ctx, &dynamodbstore.RollUpOptions{
		From: ref.Start, Until: ref.Start.Add(ref.Kind.Step()), FlagSets: []string{ref.FlagSet},
		Kinds: []store.Granularity{ref.Kind},
	})
	if err != nil {
		e.rollCount(func(s *Stats) { s.RollUpFailed++ })

		return fmt.Errorf("roll-up fold: %w", err)
	}

	e.rollCount(func(s *Stats) { s.RollUpPasses++ })

	return nil
}

func (e *Exporter) rollCount(count func(*Stats)) {
	e.ledgerMu.Lock()
	defer e.ledgerMu.Unlock()

	count(&e.ledger.stats)
}

// claim puts the claim item of the bucket for [dynamoschema.ClaimLife], unless a live claim is there. It reports
// whether this exporter holds the claim. The claim is only an economy: two regions may both take it (the replicas
// have not met yet) and then both fold, which the fold allows.
func (e *Exporter) claim(ctx context.Context, ref dynamodbstore.BucketRef, now time.Time) (bool, error) {
	partition := dynamoschema.AggHourPK(ref.FlagSet, ref.Start)
	if ref.Kind == store.Day {
		partition = dynamoschema.AggDayPK(ref.FlagSet, ref.Start)
	}

	number := func(at time.Time) types.AttributeValue {
		return &types.AttributeValueMemberN{Value: strconv.FormatInt(at.Unix(), 10)}
	}

	_, err := e.Client.UpdateItem(ctx, &dynamodb.UpdateItemInput{
		TableName: aws.String(cmp.Or(e.Table, DefaultTable)),
		Key: map[string]types.AttributeValue{
			dynamoschema.AttrPK: &types.AttributeValueMemberS{Value: partition},
			dynamoschema.AttrSK: &types.AttributeValueMemberS{Value: dynamoschema.ClaimSK},
		},
		UpdateExpression:    aws.String("SET #u = :u, #e = :e"),
		ConditionExpression: aws.String("attribute_not_exists(#u) OR #u < :now"),
		ExpressionAttributeNames: map[string]string{
			"#u": dynamoschema.AttrUntil, "#e": dynamoschema.AttrExp,
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":u": number(now.Add(dynamoschema.ClaimLife)), ":e": number(now.Add(dynamoschema.ClaimLife + claimKeep)),
			":now": number(now),
		},
	})
	if err == nil {
		return true, nil
	}

	if code, replied := dynamoschema.ErrorCode(err); replied && code == codeConditionFailed {
		return false, nil
	}

	return false, fmt.Errorf("claim: %w", err)
}

// noteRollUp logs the failure of the passes of the duty: one record when they start failing (with the class of the
// failure), one when they work again, nothing in between.
func (e *Exporter) noteRollUp(ctx context.Context, failure error) {
	e.mu.Lock()
	changed := (failure != nil) != e.rollFailing
	e.rollFailing = failure != nil
	e.mu.Unlock()

	if !changed {
		return
	}

	logger := logctx.Component(logctx.From(ctx), componentExporter)

	if failure != nil {
		logger.LogAttrs(ctx, slog.LevelWarn,
			"the usage exporter could not roll up a closed bucket: reads of it stay right on the slower path, and the "+
				"pass is tried again (the roll-up needs dynamodb:Query, BatchGetItem, BatchWriteItem and UpdateItem on the table)",
			slogkit.Err(dynamoschema.Reduce(failure)))

		return
	}

	logger.LogAttrs(ctx, slog.LevelInfo, "the usage exporter rolls up closed buckets again")
}
