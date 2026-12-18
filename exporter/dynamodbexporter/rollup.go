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

	"github.com/blackbirdworks/semaphore/internal/usagekit/dynamoschema"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/poller"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/dynamodbrollup"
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
	// RollUpBackoffBase is how long a bucket whose fold failed is left alone after the first failure; every further
	// failure in a row doubles it, up to [RollUpBackoffCap].
	RollUpBackoffBase = 10 * time.Minute
	// RollUpBackoffCap is the longest time a failing bucket is left alone.
	RollUpBackoffCap = 2 * time.Hour
)

// Roller is what the exporter needs of the roll-up of closed buckets: [dynamodbrollup.Roller] is one. A nil Roller
// turns the roll-up of the exporter off.
type Roller interface {
	PeekMarkers(ctx context.Context, refs []dynamodbrollup.BucketRef) ([]dynamodbrollup.Marker, error)
	RollUp(ctx context.Context, opts *dynamodbrollup.RollUpOptions) (dynamodbrollup.RollUpReport, error)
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
func dueBuckets(set string, now time.Time) []dynamodbrollup.BucketRef {
	var refs []dynamodbrollup.BucketRef

	oldestEnd := now.Add(-dynamoschema.RollUpHorizon)
	newestEnd := now.Add(-dynamoschema.FirstPassAge)

	for _, res := range []store.Granularity{store.Hour, store.Day} {
		step := res.Step()

		for start := oldestEnd.UTC().Truncate(step); !start.Add(step).After(newestEnd); start = start.Add(step) {
			if start.Add(step).Before(oldestEnd) {
				continue
			}

			refs = append(refs, dynamodbrollup.BucketRef{FlagSet: set, Kind: res, Start: start})
		}
	}

	return refs
}

// rollRound is one round of the roll-up: for every flag set this exporter knows it asks for the markers (eventually
// consistent reads, in batches) of the buckets that are due ([dueBuckets]) and whose due pass it has not seen covered,
// and folds each one whose marker does not cover the pass that is due now ([dynamoschema.PassDue]). Which buckets are
// looked at depends on the time only, never on what this relay counted, so a fleet that was replaced since the
// buckets were counted still folds them. It makes a root span of its own, and only when there is a flag set. The fold
// has no bound of its own, but each call keeps the request timeout of the connection.
func (e *Exporter) rollRound(ctx context.Context) error {
	defer e.rollCount(func(s *Stats) { s.RollUpRounds++ })

	sets := e.knownSets()
	if len(sets) == 0 {
		return nil
	}

	spanName, spanOpts := tracing.Background(tracing.ComponentExporter, rollUpOperation)

	ctx, span := e.Tracing.Tracer().Start(ctx, spanName, spanOpts...)
	defer span.End()

	now := e.clockNow()
	e.forgetCovered(now)

	var failures []error

	for _, set := range sets {
		if ctx.Err() != nil {
			return nil
		}

		errs := e.rollSet(ctx, set, now)
		if ctx.Err() == nil {
			failures = append(failures, errs...)
		}
	}

	e.noteRollUp(ctx, failures)

	return nil
}

// forgetCovered drops what the memory holds of buckets that left the horizon.
func (e *Exporter) forgetCovered(now time.Time) {
	e.ledgerMu.Lock()
	defer e.ledgerMu.Unlock()

	for ref := range e.ledger.covered {
		if bucketEnd(itemKey{start: ref.start, day: ref.day}).Before(now.Add(-dynamoschema.RollUpHorizon)) {
			delete(e.ledger.covered, ref)
		}
	}

	for ref := range e.ledger.failing {
		if bucketEnd(itemKey{start: ref.start, day: ref.day}).Before(now.Add(-dynamoschema.RollUpHorizon)) {
			delete(e.ledger.failing, ref)
			delete(e.ledger.retry, ref)
		}
	}
}

// backoff is how long a bucket is left alone after its streak-th failure in a row: [RollUpBackoffBase], doubled for
// each further failure, up to [RollUpBackoffCap].
func backoff(streak int) time.Duration {
	delay := RollUpBackoffBase

	for range streak - 1 {
		delay *= 2
		if delay >= RollUpBackoffCap {
			return RollUpBackoffCap
		}
	}

	return delay
}

func refKey(ref dynamodbrollup.BucketRef) bucketRef {
	return bucketRef{set: ref.FlagSet, start: ref.Start.Unix(), day: ref.Kind == store.Day}
}

// notCovered are the buckets whose due pass this exporter has not seen covered.
func (e *Exporter) notCovered(refs []dynamodbrollup.BucketRef, now time.Time) ([]dynamodbrollup.BucketRef, []int) {
	e.ledgerMu.Lock()
	defer e.ledgerMu.Unlock()

	var (
		asked []dynamodbrollup.BucketRef
		due   []int
	)

	for _, ref := range refs {
		pass := dueFor(ref, now)
		if pass == 0 {
			continue
		}

		if e.ledger.covered[refKey(ref)] >= int64(pass) {
			continue
		}

		if held, waits := e.ledger.retry[refKey(ref)]; waits && now.Before(held.at) {
			continue
		}

		asked = append(asked, ref)
		due = append(due, pass)
	}

	return asked, due
}

func dueFor(ref dynamodbrollup.BucketRef, now time.Time) int {
	return dynamoschema.PassDue(bucketEnd(itemKey{start: ref.Start.Unix(), day: ref.Kind == store.Day}), now)
}

// see notes that a marker covers the pass of the bucket.
func (e *Exporter) see(ref dynamodbrollup.BucketRef, pass int64) {
	e.ledgerMu.Lock()
	defer e.ledgerMu.Unlock()

	if e.ledger.covered == nil {
		e.ledger.covered = map[bucketRef]int64{}
	}

	key := refKey(ref)
	e.ledger.covered[key] = max(e.ledger.covered[key], pass)
}

// rollSet makes the passes of one flag set that are due. A bucket that fails does not stop the newer ones: the
// failures are returned and the buckets that failed are asked about again next round.
func (e *Exporter) rollSet(ctx context.Context, set string, now time.Time) []error {
	refs, due := e.notCovered(dueBuckets(set, now), now)
	if len(refs) == 0 {
		return nil
	}

	e.rollCount(func(s *Stats) { s.RollUpMarkerReads += len(refs) })

	var failures []error

	markers, err := e.Roller.PeekMarkers(ctx, refs)
	if err != nil {
		e.rollCount(func(s *Stats) { s.RollUpFailed++ })

		failures = append(failures, fmt.Errorf("roll-up markers: %w", err))

		// a store that fails the whole read gives no markers; one that fails some keys gives the others (Unread marks
		// the failed ones): the buckets that were read go on
		if len(markers) != len(refs) {
			return failures
		}
	}

	for i, ref := range refs {
		if ctx.Err() != nil {
			return append(failures, fmt.Errorf("roll-up: %w", ctx.Err()))
		}

		if markers[i].Unread {
			e.failed(ref)

			continue
		}

		if markers[i].Found {
			e.see(ref, markers[i].Pass)

			if markers[i].Pass >= int64(due[i]) {
				e.settled(ref)
				e.rollCount(func(s *Stats) { s.RollUpSkippedMarker++ })

				continue
			}
		}

		err = e.rollOne(ctx, ref, now, due[i])
		if err != nil {
			failures = append(failures, err)
		}
	}

	return failures
}

// rollOne takes the claim of one bucket and folds it.
func (e *Exporter) rollOne(ctx context.Context, ref dynamodbrollup.BucketRef, _ time.Time, pass int) error {
	taken, err := e.claim(ctx, ref)
	if err != nil {
		e.failed(ref)
		e.rollCount(func(s *Stats) { s.RollUpFailed++ })

		return fmt.Errorf("roll-up claim: %w", err)
	}

	if !taken {
		e.rollCount(func(s *Stats) { s.RollUpSkippedClaim++ })

		return nil
	}

	report, err := e.Roller.RollUp(ctx, &dynamodbrollup.RollUpOptions{
		From: ref.Start, Until: ref.Start.Add(ref.Kind.Step()), FlagSets: []string{ref.FlagSet},
		Kinds: []store.Granularity{ref.Kind},
	})
	if err != nil {
		e.failed(ref)
		e.rollCount(func(s *Stats) { s.RollUpFailed++ })

		return fmt.Errorf("roll-up fold: %w", err)
	}

	e.see(ref, int64(pass))
	e.settled(ref)

	if report.BucketsFolded == 0 {
		// the strong read of the marker inside the fold found the pass covered already (the eventually consistent read
		// of this round had not seen it yet): nothing was folded, nothing is counted as a fold
		e.rollCount(func(s *Stats) { s.RollUpSkippedMarker++ })

		return nil
	}

	e.rollCount(func(s *Stats) { s.RollUpPasses++ })

	return nil
}

// failed notes that the pass of the bucket failed: the failure stays pending (no recovery is logged) until a fold
// succeeds or a marker shows the due pass covered.
func (e *Exporter) failed(ref dynamodbrollup.BucketRef) {
	e.ledgerMu.Lock()
	defer e.ledgerMu.Unlock()

	if e.ledger.failing == nil {
		e.ledger.failing = map[bucketRef]struct{}{}
	}

	e.ledger.failing[refKey(ref)] = struct{}{}

	if e.ledger.retry == nil {
		e.ledger.retry = map[bucketRef]retryState{}
	}

	held := e.ledger.retry[refKey(ref)]
	held.streak++
	held.at = e.clockNow().Add(backoff(held.streak))
	e.ledger.retry[refKey(ref)] = held
}

// settled ends the pending failure of the bucket.
func (e *Exporter) settled(ref dynamodbrollup.BucketRef) {
	e.ledgerMu.Lock()
	defer e.ledgerMu.Unlock()

	delete(e.ledger.failing, refKey(ref))
	delete(e.ledger.retry, refKey(ref))
}

// pending is the number of buckets whose last attempt failed and that no fold or marker has settled since.
func (e *Exporter) pending() int {
	e.ledgerMu.Lock()
	defer e.ledgerMu.Unlock()

	return len(e.ledger.failing)
}

func (e *Exporter) rollCount(count func(*Stats)) {
	e.ledgerMu.Lock()
	defer e.ledgerMu.Unlock()

	count(&e.ledger.stats)
}

// claim puts the claim item of the bucket for [dynamoschema.ClaimLife], unless a live claim is there. It reports
// whether this exporter holds the claim. The claim is only an economy: two regions may both take it (the replicas
// have not met yet) and then both fold, which the fold allows.
func (e *Exporter) claim(ctx context.Context, ref dynamodbrollup.BucketRef) (bool, error) {
	// the clock is read here, not at the start of the round: an earlier fold of the round may have taken a while, and
	// the lease runs from the moment of the claim
	now := e.clockNow()

	partition := dynamoschema.AggHourPK(ref.FlagSet, ref.Start)
	if ref.Kind == store.Day {
		partition = dynamoschema.AggDayPK(ref.FlagSet, ref.Start)
	}

	number := func(at time.Time) types.AttributeValue {
		return &types.AttributeValueMemberN{Value: strconv.FormatInt(at.Unix(), 10)}
	}

	// the loop context has no deadline: the call has the request timeout of the exporter
	ctx, cancel := context.WithTimeout(ctx, e.timeout())
	defer cancel()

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

// failureClasses reduces the failures of a round to one error for each class.
func failureClasses(failures []error) map[string]error {
	classes := map[string]error{}

	for _, failure := range failures {
		// an error of the fold has been reduced by the store already (its code is in it); a claim has not
		reduced := dynamoschema.Reduce(failure)

		class, replied := store.ReplyCode(failure)
		if !replied {
			class, replied = store.ReplyCode(reduced)
		}

		if !replied {
			class = reduced.Error()
		} else {
			reduced = store.Replied(class)
		}

		classes[class] = reduced
	}

	return classes
}

// noteRollUp logs the failures of the passes of the duty: one record for each class of failure (the reduced error)
// when it first shows, one when a round works again, nothing in between. A round that fails in another class logs that
// class once, and the classes are forgotten when a round works.
func (e *Exporter) noteRollUp(ctx context.Context, failures []error) {
	classes := failureClasses(failures)

	var fresh []string

	waiting := e.pending()

	e.mu.Lock()

	for class := range classes {
		if _, known := e.rollClasses[class]; !known {
			fresh = append(fresh, class)
		}
	}

	// a round that fails nowhere is a recovery only when no bucket still waits on a failed fold (a bucket whose claim
	// is held by the failed attempt is skipped, which says nothing about the store)
	idle := len(classes) == 0 && waiting == 0
	recovered := idle && len(e.rollClasses) > 0

	if idle {
		e.rollClasses = nil
	} else if len(classes) > 0 {
		if e.rollClasses == nil {
			e.rollClasses = map[string]struct{}{}
		}

		for _, class := range fresh {
			e.rollClasses[class] = struct{}{}
		}
	}

	e.mu.Unlock()

	logger := logctx.Component(logctx.From(ctx), componentExporter)

	for _, class := range slices.Sorted(slices.Values(fresh)) {
		logger.LogAttrs(ctx, slog.LevelWarn,
			"the usage exporter could not roll up a closed bucket: a read of it uses the slower packed items when its "+
				"aggregate is missing or incomplete, but an aggregate that an earlier pass wrote complete is read as it is "+
				"and may miss late counts until the pass succeeds; the pass is tried again (the roll-up needs dynamodb:Query, "+
				"BatchGetItem, BatchWriteItem and UpdateItem on the table)",
			slogkit.Err(classes[class]))
	}

	if recovered {
		logger.LogAttrs(ctx, slog.LevelInfo, "the usage exporter rolls up closed buckets again")
	}
}
