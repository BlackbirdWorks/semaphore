package dynamodbexporter_test

import (
	"context"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/aws-sdk-go-v2/service/dynamodb/types"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/dynamodbexporter"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/adapters/dynamodbstore"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/dynamoschema"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
	"github.com/blackbirdworks/semaphore/testhelpers/ddbglobal"
)

const (
	eastRegion  = "east"
	westRegion  = "west"
	globalTable = "usage_table"
	globalSet   = "prod"
	lag         = 5 * time.Second
)

// start is the first instant of the global table scenarios: ten past the hour, so that nothing crosses an hour.
func start() time.Time { return time.Date(2099, 6, 15, 10, 10, 0, 0, time.UTC) }

func hourOfStart() time.Time { return start().Truncate(time.Hour) }

// world is a global table with replicas in two regions, and what each scenario needs to use it.
type world struct {
	table *ddbglobal.Table
}

func newWorld() *world {
	table := ddbglobal.New(start(), eastRegion, westRegion)
	table.SetLag(lag)

	return &world{table: table}
}

// writer is a relay instance: an exporter on a client, with the clock of the table.
func (w *world) writer(client dynamodbexporter.Client) *dynamodbexporter.Exporter {
	return &dynamodbexporter.Exporter{
		Client: client, Now: w.table.Now, Table: globalTable,
		HourlyRetention: 168 * time.Hour, DailyRetention: 720 * time.Hour, LastUsedRetention: 24 * time.Hour,
	}
}

func (w *world) flush(t *testing.T, exp *dynamodbexporter.Exporter, flag string, count int64) {
	t.Helper()

	require.NoError(
		t,
		exp.Export(t.Context(), []exporter.ExportableEvent{usageEvent(globalSet, flag, count, w.table.Now())}),
	)
}

// read is the count of a flag in the hour that holds the start, read in a region.
func (w *world) read(t *testing.T, region, flag string) int64 {
	t.Helper()

	reader, err := dynamodbstore.New(w.table.Region(region), globalTable, dynamodbstore.WithNow(w.table.Now))
	require.NoError(t, err)

	got, err := reader.Counts(
		t.Context(),
		globalSet,
		store.Hour,
		hourOfStart(),
		hourOfStart().Add(time.Hour),
		[]string{flag},
	)
	require.NoError(t, err)
	require.Len(t, got, 1)

	whole, err := reader.Counts(t.Context(), globalSet, store.Hour, hourOfStart(), hourOfStart().Add(time.Hour), nil)
	require.NoError(t, err)

	for _, series := range whole {
		if series.Key == flag {
			assert.Equal(t, got[0].Buckets[0].Count, series.Buckets[0].Count, "named keys and the whole set agree")
		}
	}

	return got[0].Buckets[0].Count
}

// converge lets the replication finish.
func (w *world) converge() { w.table.Advance(2 * lag) }

// wrapped is the error of a call that a test client passes on, with a prefix; nil stays nil.
func wrapped(err error) error {
	if err == nil {
		return nil
	}

	return fmt.Errorf("test client: %w", err)
}

// oldShape is the write of earlier versions, as a hand-written request: ADD to the item that every relay shared. It
// is here to show that the model loses counts with it; the product code does not have it.
func oldShape(client dynamodbexporter.Client, flag string, count int64) error {
	_, err := client.UpdateItem(context.Background(), &dynamodb.UpdateItemInput{
		TableName:        aws.String(globalTable),
		Key:              legacyKey(flag),
		UpdateExpression: aws.String("SET #exp = :exp ADD #n :n"),
		ExpressionAttributeNames: map[string]string{
			"#n": "n", "#exp": "exp",
		},
		ExpressionAttributeValues: map[string]types.AttributeValue{
			":n":   &types.AttributeValueMemberN{Value: strconv.FormatInt(count, 10)},
			":exp": &types.AttributeValueMemberN{Value: "4085211600"},
		},
	})

	return wrapped(err)
}

func legacyKey(flag string) map[string]types.AttributeValue {
	return map[string]types.AttributeValue{
		"pk": &types.AttributeValueMemberS{Value: dynamoschema.LegacyHourPK(globalSet, hourOfStart())},
		"sk": &types.AttributeValueMemberS{Value: flag},
	}
}

// (a) Several writers in each of two regions count the same flags: the totals are exact in both regions once the
// replication is done.
func TestGlobalTable_WritersInTwoRegionsLoseNothing(t *testing.T) {
	t.Parallel()

	w := newWorld()
	writers := []*dynamodbexporter.Exporter{
		w.writer(w.table.Region(eastRegion)), w.writer(w.table.Region(eastRegion)),
		w.writer(w.table.Region(westRegion)), w.writer(w.table.Region(westRegion)),
	}

	// each writer flushes three times, 1 s apart, all inside the lag
	var wantF1, wantF2 int64

	for round := range int64(3) {
		for i, exp := range writers {
			w.flush(t, exp, "f1", round+int64(i)+1)
			w.flush(t, exp, "f2", 10*(int64(i)+1))

			wantF1 += round + int64(i) + 1
			wantF2 += 10 * (int64(i) + 1)
		}

		w.table.Advance(time.Second)
	}

	require.Equal(t, int64(42), wantF1, "the scenario adds up to 42 for f1 and 300 for f2")
	require.Equal(t, int64(300), wantF2)

	w.converge()

	for _, region := range []string{eastRegion, westRegion} {
		assert.Equal(t, wantF1, w.read(t, region, "f1"), region)
		assert.Equal(t, wantF2, w.read(t, region, "f2"), region)
	}
}

// (b) The same scenario with the write of earlier versions loses counts: the model has teeth.
func TestGlobalTable_OldWriteShapeLosesCounts(t *testing.T) {
	t.Parallel()

	w := newWorld()

	// east adds 5, then west adds 7 before the 5 has reached it: each replica holds the sum it knows of
	require.NoError(t, oldShape(w.table.Region(eastRegion), "f1", 5))
	w.table.Advance(time.Second)
	require.NoError(t, oldShape(w.table.Region(westRegion), "f1", 7))
	w.converge()

	reader, err := dynamodbstore.New(w.table.Region(eastRegion), globalTable, dynamodbstore.WithNow(w.table.Now))
	require.NoError(t, err)

	got, err := reader.Counts(
		t.Context(),
		globalSet,
		store.Hour,
		hourOfStart(),
		hourOfStart().Add(time.Hour),
		[]string{"f1"},
	)
	require.NoError(t, err)

	// the later write won as a whole item: 7, and the 5 is gone, where 12 were counted
	assert.Equal(t, int64(7), got[0].Buckets[0].Count)
}

// routing sends each call to the region that is set: one name in front of the replicas.
type routing struct {
	region string
	mu     sync.Mutex
}

func (r *routing) set(region string) {
	r.mu.Lock()
	defer r.mu.Unlock()

	r.region = region
}

func (r *routing) get() string {
	r.mu.Lock()
	defer r.mu.Unlock()

	return r.region
}

// (c) One writer whose calls go to the other replica in the middle of a bucket, inside the lag, counts exactly.
func TestGlobalTable_RoutingFlipsMidBucket(t *testing.T) {
	t.Parallel()

	w := newWorld()
	route := &routing{region: eastRegion}
	exp := w.writer(w.table.Routed(route.get))

	w.flush(t, exp, "f1", 5)
	w.table.Advance(time.Second)
	route.set(westRegion)
	w.flush(t, exp, "f1", 3)
	w.table.Advance(time.Second)
	route.set(eastRegion)
	w.flush(t, exp, "f1", 4)
	w.converge()

	for _, region := range []string{eastRegion, westRegion} {
		assert.Equal(t, int64(12), w.read(t, region, "f1"), region)
	}
}

// applyThenFail applies the calls to the table and answers with an error: the answer is lost.
type applyThenFail struct {
	client dynamodbexporter.Client
	mu     sync.Mutex
	lose   int
}

func (a *applyThenFail) UpdateItem(
	ctx context.Context, req *dynamodb.UpdateItemInput, opts ...func(*dynamodb.Options),
) (*dynamodb.UpdateItemOutput, error) {
	out, err := a.client.UpdateItem(ctx, req, opts...)

	a.mu.Lock()
	defer a.mu.Unlock()

	if err == nil && a.lose != 0 {
		if a.lose > 0 {
			a.lose--
		}

		return nil, errRefused
	}

	return out, wrapped(err)
}

func (a *applyThenFail) set(lose int) {
	a.mu.Lock()
	defer a.mu.Unlock()

	a.lose = lose
}

// (d) The answer of a write is lost: the repeat inside the flush, and the repeat of the whole flush by the manager
// (the same records again, with new ones), count nothing twice.
func TestGlobalTable_RetryAfterLostAnswerCountsOnce(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// lose is the number of answers that are lost: -1 for all of them (the flush fails)
		lose int
	}{
		{name: "the repeat inside the flush", lose: 2},
		{name: "the whole flush fails and is sent again", lose: -1},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			w := newWorld()
			lossy := &applyThenFail{client: w.table.Region(eastRegion), lose: tt.lose}
			exp := w.writer(lossy)
			events := []exporter.ExportableEvent{usageEvent(globalSet, "f1", 5, w.table.Now())}

			err := exp.Export(t.Context(), events)
			if tt.lose < 0 {
				require.Error(t, err)
			} else {
				require.NoError(t, err)
			}

			lossy.set(0)
			w.table.Advance(time.Second)

			// the manager sends the same records again, now with a new one
			again := slices.Concat(events, []exporter.ExportableEvent{usageEvent(globalSet, "f1", 2, w.table.Now())})
			if tt.lose >= 0 {
				again = []exporter.ExportableEvent{usageEvent(globalSet, "f1", 2, w.table.Now())}
			}

			require.NoError(t, exp.Export(t.Context(), again))
			w.converge()

			for _, region := range []string{eastRegion, westRegion} {
				assert.Equal(t, int64(7), w.read(t, region, "f1"), region)
			}
		})
	}
}

// recorder keeps the calls that it passes on.
type recorder struct {
	client dynamodbexporter.Client
	calls  []*dynamodb.UpdateItemInput
	mu     sync.Mutex
}

func (r *recorder) UpdateItem(
	ctx context.Context, req *dynamodb.UpdateItemInput, opts ...func(*dynamodb.Options),
) (*dynamodb.UpdateItemOutput, error) {
	r.mu.Lock()
	r.calls = append(r.calls, req)
	r.mu.Unlock()

	out, err := r.client.UpdateItem(ctx, req, opts...)

	return out, wrapped(err)
}

// (e) An older call of a writer that arrives after a newer one does not lower the total.
func TestGlobalTable_OutOfOrderArrival(t *testing.T) {
	t.Parallel()

	w := newWorld()
	rec := &recorder{client: w.table.Region(eastRegion)}
	exp := w.writer(rec)

	w.flush(t, exp, "f1", 5)
	rec.mu.Lock()
	older := rec.calls[len(rec.calls)-1]
	rec.mu.Unlock()

	w.table.Advance(time.Second)
	w.flush(t, exp, "f1", 3)

	// the first call is delivered again, late: the same request as before
	_, err := rec.client.UpdateItem(t.Context(), older)
	require.Error(t, err)

	code, replied := dynamoschema.ErrorCode(err)
	require.True(t, replied)
	assert.Equal(t, "ConditionalCheckFailedException", code)
	assert.Equal(t, 1, w.table.Stats(eastRegion).Refused)

	w.converge()
	assert.Equal(t, int64(8), w.read(t, westRegion, "f1"))
}

// (f) A restarted relay is a new writer that starts from zero: the old total stays, the new one adds to it.
func TestGlobalTable_PodRestart(t *testing.T) {
	t.Parallel()

	w := newWorld()
	first := w.writer(w.table.Region(eastRegion))

	w.flush(t, first, "f1", 5)
	w.table.Advance(time.Second)

	restarted := w.writer(w.table.Region(westRegion))
	w.flush(t, restarted, "f1", 3)
	w.flush(t, restarted, "f1", 4)
	w.converge()

	for _, region := range []string{eastRegion, westRegion} {
		assert.Equal(t, int64(12), w.read(t, region, "f1"), region)
	}
}

// (g) Counters of earlier versions, written with ADD on the shared item, are summed with the ones of the writers.
func TestGlobalTable_OldItemsAreRead(t *testing.T) {
	t.Parallel()

	w := newWorld()

	require.NoError(t, oldShape(w.table.Region(eastRegion), "f1", 100))
	w.table.Advance(time.Second)
	w.flush(t, w.writer(w.table.Region(westRegion)), "f1", 7)
	w.flush(t, w.writer(w.table.Region(eastRegion)), "f1", 8)
	w.converge()

	for _, region := range []string{eastRegion, westRegion} {
		assert.Equal(t, int64(115), w.read(t, region, "f1"), region)
	}
}

// A record for a bucket that is past its end and its lateness goes under a writer key of its own, counts once when the
// flush is sent again, and does not hold memory.
func TestGlobalTable_LateRecords(t *testing.T) {
	t.Parallel()

	w := newWorld()
	exp := w.writer(w.table.Region(eastRegion))
	lost := &applyThenFail{client: w.table.Region(eastRegion)}
	late := w.writer(lost)

	w.flush(t, exp, "f1", 5)
	w.flush(t, late, "f1", 1)
	assert.Equal(t, 2, exp.Tracked(), "the hour and the day of f1")

	// three hours later: the hour is over by more than the lateness
	w.table.Advance(3 * time.Hour)

	record := []exporter.ExportableEvent{usageEvent(globalSet, "f1", 4, start())}

	require.NoError(t, exp.Export(t.Context(), record))
	assert.Equal(t, 1, exp.Tracked(), "the hour is gone from memory, the day is held")

	// a late record whose flush fails after it was applied, and is sent again: counted once
	lost.set(-1)
	require.Error(t, late.Export(t.Context(), record))
	lost.set(0)
	require.NoError(t, late.Export(t.Context(), record))
	w.converge()

	assert.Equal(t, int64(5+1+4+4), w.read(t, westRegion, "f1"))
}

// outage is a client that fails the counter writes of one flag ("" for every flag): not applied (the request never
// arrived) or applied with a lost answer.
type outage struct {
	client dynamodbexporter.Client
	flag   string
	mu     sync.Mutex
	mode   outageMode
}

type outageMode int

const (
	outageNone outageMode = iota
	outageNotApplied
	outageLostAnswer
)

func (o *outage) UpdateItem(
	ctx context.Context, req *dynamodb.UpdateItemInput, opts ...func(*dynamodb.Options),
) (*dynamodb.UpdateItemOutput, error) {
	o.mu.Lock()
	mode, flag := o.mode, o.flag
	o.mu.Unlock()

	sk := attr(req.Key["sk"])
	counter := strings.Contains(sk, "#")
	hit := counter && mode != outageNone && (flag == "" || strings.HasPrefix(sk, flag+"#"))

	if hit && mode == outageNotApplied {
		return nil, errRefused
	}

	out, err := o.client.UpdateItem(ctx, req, opts...)
	if hit && err == nil {
		return nil, errRefused
	}

	return out, wrapped(err)
}

func (o *outage) set(flag string, mode outageMode) {
	o.mu.Lock()
	defer o.mu.Unlock()

	o.flag, o.mode = flag, mode
}

// The five ways a flush can end that the manager answers with a repeat or with a drop: the stored sum is what the
// manager delivered, plus what landed of a flush that it dropped afterwards, never less than what landed and never
// counted twice.
func TestGlobalTable_FailureThenRepeatOrDrop(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		// flag is the flag whose writes fail in the first flush ("" every flag), and mode how
		flag string
		mode outageMode
		// next is the count of the new record of f1
		next   int64
		wantF1 int64
		wantF2 int64
		// drop: the manager drops the records of the failed flush; they are sent again otherwise, with a new one
		drop bool
	}{
		{name: "partial failure, then the repeat", flag: "f2", mode: outageNotApplied, next: 2, wantF1: 7, wantF2: 7},
		{
			name:   "partial failure, then a drop",
			flag:   "f2",
			mode:   outageNotApplied,
			drop:   true,
			next:   2,
			wantF1: 7,
			wantF2: 0,
		},
		{name: "total failure, then the repeat", mode: outageNotApplied, next: 2, wantF1: 7, wantF2: 7},
		{name: "lost answer, then the repeat", mode: outageLostAnswer, next: 2, wantF1: 7, wantF2: 7},
		{name: "lost answer, then a drop", mode: outageLostAnswer, drop: true, next: 2, wantF1: 7, wantF2: 7},
		{
			name:   "lost answer, then a drop and a larger count",
			mode:   outageLostAnswer,
			drop:   true,
			next:   9,
			wantF1: 14,
			wantF2: 7,
		},
		{
			name:   "lost answer of one flag, then a drop",
			flag:   "f1",
			mode:   outageLostAnswer,
			drop:   true,
			next:   9,
			wantF1: 14,
			wantF2: 7,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			w := newWorld()
			lossy := &outage{client: w.table.Region(eastRegion)}
			exp := w.writer(lossy)

			first := []exporter.ExportableEvent{
				usageEvent(globalSet, "f1", 5, w.table.Now()), usageEvent(globalSet, "f2", 7, w.table.Now()),
			}

			lossy.set(tt.flag, tt.mode)
			require.Error(t, exp.Export(t.Context(), first))
			lossy.set("", outageNone)

			w.table.Advance(time.Second)

			next := usageEvent(globalSet, "f1", tt.next, w.table.Now())
			again := []exporter.ExportableEvent{next}

			if !tt.drop {
				again = []exporter.ExportableEvent{first[0], first[1], next}
			}

			require.NoError(t, exp.Export(t.Context(), again))
			w.converge()

			for _, region := range []string{eastRegion, westRegion} {
				assert.Equal(t, tt.wantF1, w.read(t, region, "f1"), region+" f1")
			}

			if tt.wantF2 != 0 || !tt.drop {
				assert.Equal(t, tt.wantF2, w.read(t, westRegion, "f2"), "f2")
			}
		})
	}
}
