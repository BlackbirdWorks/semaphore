package dynamodbexporter

import (
	"cmp"
	"context"
	"crypto/rand"
	"fmt"
	"log/slog"
	"math/big"
	"slices"
	"strconv"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"

	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/slogkit"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/dynamodbstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/dynamoschema"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

const (
	// rollUpOperation is the operation of the root span of one background pass that folds buckets.
	rollUpOperation = "rollup"
	// MaxRollUpJitter bounds the random wait that a relay adds to the time a bucket is due, so that the relays that
	// counted it do not all look at it in the same second.
	MaxRollUpJitter = 10 * time.Minute
	// claimKeep is how long after its end a claim item stays in the table (the table's expiry removes it).
	claimKeep = time.Hour
)

// Roller is what the exporter needs of the roll-up of closed buckets: [dynamodbstore.Roller] is one. A nil Roller
// turns the roll-up of the exporter off.
type Roller interface {
	Marker(
		ctx context.Context, flagSet string, res store.Granularity, start time.Time,
	) (dynamodbstore.Marker, error)
	RollUp(ctx context.Context, opts *dynamodbstore.RollUpOptions) (dynamodbstore.RollUpReport, error)
}

// bucketRef names one bucket this exporter counted in.
type bucketRef struct {
	set   string
	start int64
	day   bool
}

func (b bucketRef) end() time.Time { return bucketEnd(itemKey{start: b.start, day: b.day}) }

func (b bucketRef) kind() store.Granularity {
	if b.day {
		return store.Day
	}

	return store.Hour
}

// owing is what the exporter still owes a closed bucket: the first pass and the final one. The times are drawn on the
// first look (the due time of the bucket and a random jitter).
type owing struct {
	firstAt, finalAt, retryAt time.Time
	firstDone                 bool
}

// rollTask is one pass that is due.
type rollTask struct {
	ref   bucketRef
	final bool
}

// owe notes that this exporter counted in the bucket: it owes it a pass when its time comes.
func (l *ledger) owe(ref bucketRef) {
	if l.owed == nil {
		l.owed = map[bucketRef]*owing{}
	}

	if l.owed[ref] == nil {
		l.owed[ref] = &owing{}
	}
}

// rollTasks are the passes that are due at now; the first look at a bucket draws its jitter.
func (l *ledger) rollTasks(now time.Time, jitter func() time.Duration) []rollTask {
	var tasks []rollTask

	for ref, held := range l.owed {
		if held.firstAt.IsZero() {
			held.firstAt = dynamoschema.FirstPassAt(ref.end()).Add(jitter())
			held.finalAt = dynamoschema.FinalPassAt(ref.end()).Add(jitter())
		}

		if now.Before(held.retryAt) {
			continue
		}

		switch {
		case !now.Before(held.finalAt):
			tasks = append(tasks, rollTask{ref: ref, final: true})
		case !held.firstDone && !now.Before(held.firstAt):
			tasks = append(tasks, rollTask{ref: ref})
		}
	}

	slices.SortFunc(tasks, func(a, b rollTask) int {
		return cmp.Or(
			cmp.Compare(a.ref.start, b.ref.start), cmp.Compare(a.ref.set, b.ref.set), compareBool(a.ref.day, b.ref.day),
		)
	})

	return tasks
}

// rolled settles a task: a final pass ends the debt, a first one marks that part of it as paid.
func (l *ledger) rolled(task rollTask) {
	if task.final {
		delete(l.owed, task.ref)

		return
	}

	if held := l.owed[task.ref]; held != nil {
		held.firstDone = true
	}
}

// rollLater makes the bucket wait until at before it is looked at again.
func (l *ledger) rollLater(task rollTask, at time.Time) {
	if held := l.owed[task.ref]; held != nil {
		held.retryAt = at
	}
}

// jitter is the random wait of the first look at a bucket: the injected source, or a random one.
func (e *Exporter) jitter() time.Duration {
	if e.Jitter != nil {
		return min(max(e.Jitter(MaxRollUpJitter), 0), MaxRollUpJitter)
	}

	n, err := rand.Int(rand.Reader, big.NewInt(int64(MaxRollUpJitter)))
	if err != nil {
		return 0
	}

	return time.Duration(n.Int64())
}

// rollUpDuty makes the passes that are due. It makes a root span of its own and only when there is a pass to make.
// A pass that is refused (a claim that is held, a marker that covers it) costs one or two requests; a fold costs what
// the roll-up costs. The duty is sequential: the buckets one after the other.
func (e *Exporter) rollUpDuty(ctx context.Context) {
	if e.Roller == nil {
		return
	}

	now := e.clockNow()

	e.ledgerMu.Lock()
	tasks := e.ledger.rollTasks(now, e.jitter)
	e.ledgerMu.Unlock()

	if len(tasks) == 0 {
		return
	}

	ctx, span := e.Tracing.Background(ctx, tracing.ComponentExporter, rollUpOperation)
	defer span.End()

	var failure error

	for _, task := range tasks {
		if ctx.Err() != nil {
			return
		}

		err := e.rollOne(ctx, task, now)
		if err != nil && ctx.Err() == nil {
			failure = err
		}
	}

	e.noteRollUp(ctx, failure)
}

// rollOne makes one pass: the marker, then the claim, then the fold.
func (e *Exporter) rollOne(ctx context.Context, task rollTask, now time.Time) error {
	ref := task.ref

	marker, err := e.Roller.Marker(ctx, ref.set, ref.kind(), time.Unix(ref.start, 0))
	if err != nil {
		e.rollFailed(task, now)

		return fmt.Errorf("roll-up marker: %w", err)
	}

	if marker.Found && (marker.Final || !task.final) {
		e.rollCount(func(s *Stats) { s.RollUpSkippedMarker++ }, func(l *ledger) { l.rolled(task) })

		return nil
	}

	taken, err := e.claim(ctx, ref, now)
	if err != nil {
		e.rollFailed(task, now)

		return fmt.Errorf("roll-up claim: %w", err)
	}

	if !taken {
		e.rollCount(func(s *Stats) { s.RollUpSkippedClaim++ }, func(l *ledger) {
			l.rollLater(task, now.Add(dynamoschema.ClaimLife))
		})

		return nil
	}

	_, err = e.Roller.RollUp(ctx, &dynamodbstore.RollUpOptions{
		From: time.Unix(ref.start, 0), Until: ref.end(), FlagSets: []string{ref.set},
		Kinds: []store.Granularity{ref.kind()},
	})
	if err != nil {
		e.rollFailed(task, now)

		return fmt.Errorf("roll-up fold: %w", err)
	}

	e.rollCount(func(s *Stats) { s.RollUpPasses++ }, func(l *ledger) { l.rolled(task) })

	return nil
}

func (e *Exporter) rollCount(count func(*Stats), settle func(*ledger)) {
	e.ledgerMu.Lock()
	defer e.ledgerMu.Unlock()

	count(&e.ledger.stats)
	settle(&e.ledger)
}

func (e *Exporter) rollFailed(task rollTask, now time.Time) {
	e.rollCount(func(s *Stats) { s.RollUpFailed++ }, func(l *ledger) {
		l.rollLater(task, now.Add(dynamoschema.ClaimLife))
	})
}

// claim puts the claim item of the bucket for [dynamoschema.ClaimLife], unless a live claim is there. It reports
// whether this exporter holds the claim. The claim is only an economy: two regions may both take it (the replicas
// have not met yet) and then both fold, which the fold allows.
func (e *Exporter) claim(ctx context.Context, ref bucketRef, now time.Time) (bool, error) {
	partition := dynamoschema.AggHourPK(ref.set, time.Unix(ref.start, 0))
	if ref.day {
		partition = dynamoschema.AggDayPK(ref.set, time.Unix(ref.start, 0))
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
