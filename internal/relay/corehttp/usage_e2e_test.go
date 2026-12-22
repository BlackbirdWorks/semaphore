package corehttp_test

import (
	"context"
	"encoding/json/v2"
	"fmt"
	"maps"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/loadtest"
	"github.com/blackbirdworks/semaphore/internal/relay/corehttp"
	"github.com/blackbirdworks/semaphore/internal/relay/events"
	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/internal/relay/relaycore"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
)

// usageLayout is the documented layout of the instants of a usage record: RFC 3339 in UTC, to the millisecond.
const usageLayout = "2006-01-02T15:04:05.000Z07:00"

// The keys of the records of the flags of a flag set called tenant.
const (
	keyFlag0 = "tenant/flag-0"
	keyFlag1 = "tenant/flag-1"
	keyFlag2 = "tenant/flag-2"
	keyFlag3 = "tenant/flag-3"
)

// The flags of the rig of the public flag set test.
const (
	keyZero = "flag-0"
	keyOne  = "flag-1"
)

// usageRecorder is the exporter manager of the usage records: it keeps the records it is given.
type usageRecorder struct {
	exporter.NoDrops

	got chan *exporter.UsageEvent
}

// usageClock is the clock of the core of a usage rig: the instants of the answers and the end of each window.
type usageClock struct{ ns atomic.Int64 }

// usageRig is a rig whose core has an exporter of usage records, a clock the test sets and windows the test ends.
type usageRig struct {
	*v2

	clk   *usageClock
	ticks chan time.Time
}

// usageEpoch is the start of the first window of the tests, the one instant the others derive from: the static instant
// of the package (clocktest.Instant) moved a century on. The docker tests run against a real server, which drops a key
// whose expiry is already past on the clock of the machine, so the instant lies far in the future.
func usageEpoch() time.Time { return clocktest.Instant().AddDate(100, 0, 0) }

// stamp is the text of an instant of a usage record.
func stamp(at time.Time) string { return at.UTC().Format(usageLayout) }

// exporters is the entry of the exporter of usage records, as lines of the exporters block; none for no options.
func (o *usageOptions) exporters() string {
	if o == nil {
		return ""
	}

	line := "  usage: {kind: log, eventType: usage"
	if o.flushInterval != "" {
		line += ", flushInterval: " + o.flushInterval
	}

	return line + "}\n" + o.more
}

// tune sets the clock and the ticks of the windows in the dependencies of the core; nothing for no options.
func (o *usageOptions) tune(deps *relaycore.Deps) {
	if o == nil {
		return
	}

	deps.Now = o.now
	deps.UsageTicks = o.ticks
}

// QueueEvents adds the events one by one.
func (r *usageRecorder) QueueEvents(batch []events.Event) { exporter.AddEach(r, batch) }

// AddEvent keeps the usage records: the exporter of the tests takes no other type.
func (r *usageRecorder) AddEvent(event events.Event) {
	if record, ok := event.(*exporter.UsageEvent); ok {
		r.got <- record
	}
}

func (*usageRecorder) Start() {}

func (*usageRecorder) Stop(context.Context) error { return nil }

func (c *usageClock) Now() time.Time { return time.Unix(0, c.ns.Load()).UTC() }

// at sets the clock to the epoch of the tests plus offset.
func (c *usageClock) at(offset time.Duration) { c.ns.Store(usageEpoch().Add(offset).UnixNano()) }

func newUsageRig(tb testing.TB, flags string) *usageRig {
	tb.Helper()

	return newUsageRigWith(tb, &v2Options{flags: flags})
}

func newUsageRigWith(tb testing.TB, opts *v2Options) *usageRig {
	tb.Helper()

	clk := &usageClock{}
	clk.at(0)

	ticks := make(chan time.Time)
	opts.usage = &usageOptions{now: clk.Now, ticks: ticks}

	return &usageRig{v2: newV2With(tb, opts), clk: clk, ticks: ticks}
}

// endWindow ends the window at the epoch plus offset and returns the records it made, by flag set and key. want is the
// number of records the window must hand to the exporters.
func (u *usageRig) endWindow(tb testing.TB, offset time.Duration, want int) map[string]*exporter.UsageEvent {
	tb.Helper()

	before := u.core.Usage().Stats()

	u.clk.at(offset)

	select {
	case u.ticks <- usageEpoch().Add(offset):
	case <-time.After(waitBound):
		require.FailNow(tb, "the window did not end")
	}

	require.Eventually(
		tb,
		func() bool { return u.core.Usage().Stats().Drains > before.Drains },
		waitBound,
		time.Millisecond,
	)

	assert.Equal(tb, int64(want), u.core.Usage().Stats().Queued-before.Queued, "the records handed to the exporters")

	return u.receive(tb, want)
}

// receive waits for count records at the exporter.
func (u *usageRig) receive(tb testing.TB, count int) map[string]*exporter.UsageEvent {
	tb.Helper()

	out := make(map[string]*exporter.UsageEvent, count)

	deadline := time.NewTimer(waitBound)
	defer deadline.Stop()

	for range count {
		select {
		case record := <-u.usage.got:
			out[record.FlagSet+"/"+record.Key] = record
		case <-deadline.C:
			require.FailNow(tb, "a usage record did not reach the exporter", "got %d of %d", len(out), count)
		}
	}

	return out
}

// counts is the count of each record, by flag set and key.
func recordCounts(records map[string]*exporter.UsageEvent) map[string]int64 {
	out := make(map[string]int64, len(records))
	for key, record := range records {
		out[key] = record.Count
	}

	return out
}

func (u *usageRig) allFlags(tb testing.TB, body string) {
	tb.Helper()

	status, _, _ := do(tb, http.MethodPost, u.url+pathAllFlags, body, keyHeader(tenantKey))
	require.Equal(tb, http.StatusOK, status)
}

func (u *usageRig) single(tb testing.TB, flag string) int {
	tb.Helper()

	status, _, _ := do(tb, http.MethodPost, u.url+pathOFREPOne+flag, userCtx, keyHeader(tenantKey))

	return status
}

func (u *usageRig) eval(tb testing.TB, flag string) {
	tb.Helper()

	status, _, _ := do(tb, http.MethodPost, u.url+fmt.Sprintf(pathEval, flag),
		`{"evaluationContext":{"key":"u"},"defaultValue":false}`, keyHeader(tenantKey))
	require.Equal(tb, http.StatusOK, status)
}

// bulkKeys is the keys of the flags of the answer of a bulk request.
func bulkKeys(tb testing.TB, body string) []string {
	tb.Helper()

	var answer struct {
		Flags []struct {
			Key string `json:"key"`
		} `json:"flags"`
	}

	require.NoError(tb, json.Unmarshal([]byte(body), &answer, jsonkit.Lenient()))

	keys := make([]string, 0, len(answer.Flags))
	for _, flag := range answer.Flags {
		keys = append(keys, flag.Key)
	}

	slices.Sort(keys)

	return keys
}

func windowOf(record *exporter.UsageEvent) [3]string {
	return [3]string{record.LastUsed, record.WindowStart, record.WindowEnd}
}

// A client that revalidates the answer it holds and gets 304 uses the flags of the answer: each request counts for
// every flag of it, with no flag evaluated, and a window that nobody used a flag in has no record of it.
func TestUsage_NotModifiedAnswersCountEveryFlag(t *testing.T) {
	t.Parallel()

	rig := newUsageRig(t, loadtest.ManyFlagsYAML(6))
	list := bulkList("flag-0", "flag-2", "flag-4")

	// the first request is the 200 that the relay remembers the tag of
	rig.clk.at(time.Second)

	status, header, _ := bulkPost(t, rig.v2, tenantKey, list, "")
	require.Equal(t, http.StatusOK, status)

	tag := header.Get("ETag")

	first := rig.endWindow(t, time.Minute, 3)
	assert.Equal(t, map[string]int64{keyFlag0: 1, keyFlag2: 1, "tenant/flag-4": 1}, recordCounts(first))
	assert.Equal(t, [3]string{
		stamp(usageEpoch().Add(time.Second)), stamp(usageEpoch()), stamp(usageEpoch().Add(time.Minute)),
	}, windowOf(first[keyFlag0]))

	// a client that only gets 304: five requests, none evaluates a flag
	answers, evaluations := bulkAnswers(t, rig.v2), bulkCount(t, rig.v2)

	for i := range 5 {
		rig.clk.at(time.Minute + 10*time.Second + time.Duration(i)*time.Second)

		status, _, _ = bulkPost(t, rig.v2, tenantKey, list, tag)
		require.Equal(t, http.StatusNotModified, status)
	}

	assert.InDelta(t, answers+5, bulkAnswers(t, rig.v2), 0, "a 304 counts as a bulk answer, as a 200 does")
	assert.InDelta(t, evaluations, bulkCount(t, rig.v2), 0, "no flag was evaluated for the 304")

	second := rig.endWindow(t, 2*time.Minute, 3)
	assert.Equal(t, map[string]int64{keyFlag0: 5, keyFlag2: 5, "tenant/flag-4": 5}, recordCounts(second))

	for key, record := range second {
		assert.Equal(t, [3]string{
			stamp(usageEpoch().Add(time.Minute + 14*time.Second)), stamp(usageEpoch().Add(time.Minute)),
			stamp(usageEpoch().Add(2 * time.Minute)),
		}, windowOf(record), key)
		assert.Equal(t, "usage", record.Kind)
	}

	// nobody used a flag in the third window
	assert.Empty(t, rig.endWindow(t, 3*time.Minute, 0))
}

// The 304 of the short path counts the flags that the 200 it replaces holds: the listed flags that exist (each once,
// whatever the times the list names it), or every flag of the flag set when the request names none.
func TestUsage_NotModifiedCountsTheFlagsOfTheAnswer(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		body string
	}{
		{name: "a list", body: bulkList("flag-0", "flag-2")},
		{name: "a list with names that are not flags", body: bulkList("flag-0", "no-such-flag", "flag-3", "also-not")},
		{name: "a list that names a flag twice", body: bulkList("flag-1", "flag-1", "flag-5", "flag-1")},
		{name: "a list of names that are not flags", body: bulkList("no-such-flag")},
		{name: "no list", body: plainBody},
		{name: "a list of more flags than the stack holds", body: bulkList(manyNames(40)...)},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newUsageRig(t, loadtest.ManyFlagsYAML(40))

			status, header, answer := bulkPost(t, rig.v2, tenantKey, tt.body, "")
			require.Equal(t, http.StatusOK, status)

			held := bulkKeys(t, answer)

			sent := rig.endWindow(t, time.Minute, len(held))
			assert.ElementsMatch(t, prefixed("tenant/", held), slices.Collect(maps.Keys(sent)), "the flags of the 200")

			evaluations := bulkCount(t, rig.v2)

			status, _, _ = bulkPost(t, rig.v2, tenantKey, tt.body, header.Get("ETag"))
			require.Equal(t, http.StatusNotModified, status)
			assert.InDelta(t, evaluations, bulkCount(t, rig.v2), 0, "the 304 is the short path: nothing is evaluated")

			notModified := rig.endWindow(t, 2*time.Minute, len(held))
			assert.Equal(t, recordCounts(sent), recordCounts(notModified), "the 304 counts the set that the 200 did")
		})
	}
}

func prefixed(prefix string, keys []string) []string {
	out := make([]string, 0, len(keys))
	for _, key := range keys {
		out = append(out, prefix+key)
	}

	return out
}

func manyNames(count int) []string {
	out := make([]string, 0, count+3)
	for i := range count {
		out = append(out, fmt.Sprintf("flag-%d", i))
	}

	return append(out, "flag-3", "flag-7", "flag-0")
}

// The 304 of a request that the relay evaluates (a flag with a scheduled rollout is in the answer) counts like the 200:
// the answer is the same, so the usage is.
func TestUsage_NotModifiedAfterAnEvaluationCountsEveryFlag(t *testing.T) {
	t.Parallel()

	rig := newUsageRigWith(t, &v2Options{flags: timeFlagsYAML})
	list := bulkList("bool-flag", "scheduled-over-flag")

	status, header, _ := bulkPost(t, rig.v2, tenantKey, list, "")
	require.Equal(t, http.StatusOK, status)

	notModified := answerCounter(t, rig.v2, "_all_flag_not_modified_total")

	for i := range 5 {
		rig.clk.at(time.Duration(i+1) * time.Second)

		status, _, _ = bulkPost(t, rig.v2, tenantKey, list, header.Get("ETag"))
		require.Equal(t, http.StatusNotModified, status)
	}

	assert.InDelta(t, notModified, answerCounter(t, rig.v2, "_all_flag_not_modified_total"), 0,
		"this is not the short path: the flags were evaluated")

	got := rig.endWindow(t, time.Minute, 2)
	assert.Equal(t, map[string]int64{"tenant/bool-flag": 6, "tenant/scheduled-over-flag": 6}, recordCounts(got))
	assert.Equal(t, stamp(usageEpoch().Add(5*time.Second)), got["tenant/bool-flag"].LastUsed)
}

// Every route counts every flag it serves, whether the flag tracks its events or not; a flag that does not exist is not
// usage. The feature events stay what they were.
func TestUsage_EveryRouteCountsEveryServedFlag(t *testing.T) {
	t.Parallel()

	tests := []struct {
		run              func(t *testing.T, rig *usageRig)
		want             map[string]int64
		name             string
		wantFeatureEvent uint64
	}{
		{
			name: "single OFREP evaluations", wantFeatureEvent: 3, // flag-0 twice and the event of the missing flag
			run: func(t *testing.T, rig *usageRig) {
				t.Helper()

				assert.Equal(t, http.StatusOK, rig.single(t, "flag-0"))
				assert.Equal(t, http.StatusOK, rig.single(t, "flag-0"))
				assert.Equal(t, http.StatusOK, rig.single(t, "flag-3"), "a flag with trackEvents false")
				assert.Equal(t, http.StatusNotFound, rig.single(t, "no-such-flag"))
			},
			want: map[string]int64{keyFlag0: 2, keyFlag3: 1},
		},
		{
			name: "single evaluation of a flag with trackEvents false", wantFeatureEvent: 0,
			run: func(t *testing.T, rig *usageRig) {
				t.Helper()

				assert.Equal(t, http.StatusOK, rig.single(t, "flag-2"))
			},
			want: map[string]int64{keyFlag2: 1},
		},
		{
			name: "legacy evaluations", wantFeatureEvent: 2, // flag-1 and the event of the missing flag
			run: func(t *testing.T, rig *usageRig) {
				t.Helper()

				rig.eval(t, "flag-1")
				rig.eval(t, "flag-2")
				rig.eval(t, "flag-2")
				rig.eval(t, "no-such-flag")
			},
			want: map[string]int64{keyFlag1: 1, keyFlag2: 2},
		},
		{
			name: "bulk 200 with a list",
			run: func(t *testing.T, rig *usageRig) {
				t.Helper()

				status, _, _ := bulkPost(t, rig.v2, tenantKey, bulkList("flag-0", "flag-3", "nope"), "")
				assert.Equal(t, http.StatusOK, status)
			},
			want: map[string]int64{keyFlag0: 1, keyFlag3: 1},
		},
		{
			name: "bulk 200 without a list",
			run: func(t *testing.T, rig *usageRig) {
				t.Helper()

				status, _, _ := bulkPost(t, rig.v2, tenantKey, plainBody, "")
				assert.Equal(t, http.StatusOK, status)
			},
			want: map[string]int64{keyFlag0: 1, keyFlag1: 1, keyFlag2: 1, keyFlag3: 1},
		},
		{
			name: "all flags without a list",
			run: func(t *testing.T, rig *usageRig) {
				t.Helper()

				rig.allFlags(t, allFlagsBody)
				rig.allFlags(t, allFlagsBody)
			},
			want: map[string]int64{keyFlag0: 2, keyFlag1: 2, keyFlag2: 2, keyFlag3: 2},
		},
		{
			name: "all flags with a list",
			run: func(t *testing.T, rig *usageRig) {
				t.Helper()

				rig.allFlags(
					t,
					`{"evaluationContext":{"key":"u","custom":{"semaphore":{"flagList":["flag-2","nope","flag-2"]}}}}`,
				)
			},
			want: map[string]int64{keyFlag2: 1},
		},
		{
			name: "every route together", wantFeatureEvent: 1,
			run: func(t *testing.T, rig *usageRig) {
				t.Helper()

				rig.single(t, "flag-0")
				rig.eval(t, "flag-3")
				rig.allFlags(t, allFlagsBody)
				bulkPost(t, rig.v2, tenantKey, bulkList("flag-1"), "")
			},
			want: map[string]int64{keyFlag0: 2, keyFlag1: 2, keyFlag2: 1, keyFlag3: 2},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			// flag-0 and flag-1 track their events, flag-2 and flag-3 do not
			rig := newUsageRig(t, loadtest.ManyFlagsYAMLChanged(4, 2))

			tt.run(t, rig)

			assert.Equal(t, tt.wantFeatureEvent, rig.core.Status().Events.Queue.Accepted,
				"the feature events are the ones of the flags that track them: the usage does not add to them")
			assert.Equal(t, tt.want, recordCounts(rig.endWindow(t, time.Minute, len(tt.want))))
		})
	}
}

// A flag set that has no key (the public flags) counts like the others, and two flag sets that hold the same flag names
// count apart.
func TestUsage_FlagSetsCountApart(t *testing.T) {
	t.Parallel()

	rig := newUsageRig(t, loadtest.ManyFlagsYAML(2))
	rig.sets = append(rig.sets,
		flagspec.FlagSet{Name: otherSetName, Sources: []string{flagsObject}, APIKeys: []string{otherKey}},
		flagspec.FlagSet{Name: "public", Sources: []string{flagsObject}},
	)
	rig.publish(t)
	rig.poll(t)

	for range 3 {
		bulkPost(t, rig.v2, tenantKey, bulkList("flag-0"), "")
	}

	bulkPost(t, rig.v2, otherKey, bulkList("flag-0", "flag-1"), "")

	status, _, _ := do(
		t,
		http.MethodPost,
		rig.url+pathOFREPBulk,
		bulkList("flag-1"),
		http.Header{contentType: {applicationJSON}},
	)
	require.Equal(t, http.StatusOK, status, "no key: the public flags")

	assert.Equal(t, map[string]int64{
		keyFlag0: 3, "other/flag-0": 1, "other/flag-1": 1, flagruntime.PublicName + "/flag-1": 1,
	}, recordCounts(rig.endWindow(t, time.Minute, 4)))
}

// A reload between the requests: a flag that was removed keeps its count for one last record, a flag that was added
// counts from then, and a flag set that was renamed reports under its new name from then.
func TestUsage_ReloadBetweenRequests(t *testing.T) {
	t.Parallel()

	const added = "flag-9:\n  variations: {a: 1, b: 2}\n  defaultRule: {name: default, variation: a}\n"

	rig := newUsageRig(t, loadtest.ManyFlagsYAML(3))

	rig.single(t, "flag-0")
	rig.single(t, "flag-1")
	rig.single(t, "flag-1")

	rig.flags[flagsObject] = []byte(loadtest.ManyFlagsYAML(1) + added)
	rig.publish(t)
	rig.poll(t)

	rig.single(t, "flag-0")
	rig.single(t, "flag-9")
	rig.single(t, "flag-9")
	assert.Equal(t, http.StatusNotFound, rig.single(t, "flag-1"), "the flag is gone")

	got := rig.endWindow(t, time.Minute, 3)
	assert.Equal(t, map[string]int64{keyFlag0: 2, keyFlag1: 2, "tenant/flag-9": 2}, recordCounts(got),
		"the removed flag has its count, once")

	// the removed flags leave the ledger after a window of grace; the flags of the generation stay
	rig.endWindow(t, 2*time.Minute, 0)
	rig.endWindow(t, 3*time.Minute, 0)
	assert.Equal(t, 2, rig.core.Usage().Stats().Flags)

	// the flag set is renamed
	rig.single(t, "flag-9")

	rig.sets[0].Name = "renamed"
	rig.publish(t)
	rig.poll(t)

	rig.single(t, "flag-9")

	assert.Equal(
		t,
		map[string]int64{"tenant/flag-9": 1, "renamed/flag-9": 1},
		recordCounts(rig.endWindow(t, 4*time.Minute, 2)),
	)
}

// A graceful shutdown ends the last window: the answers since the last tick are exported before the exporters drain.
func TestUsage_ShutdownFlushesPendingCounts(t *testing.T) {
	t.Parallel()

	rig := newUsageRig(t, loadtest.ManyFlagsYAML(3))

	rig.clk.at(30 * time.Second)
	rig.single(t, "flag-0")
	rig.allFlags(t, allFlagsBody)

	rig.clk.at(45 * time.Second)

	ctx, cancel := context.WithTimeout(t.Context(), waitBound)
	defer cancel()

	_, err := rig.core.DrainEvents(ctx)
	require.NoError(t, err)

	got := rig.receive(t, 3)
	assert.Equal(t, map[string]int64{keyFlag0: 2, keyFlag1: 1, keyFlag2: 1}, recordCounts(got))

	for _, record := range got {
		assert.Equal(t, stamp(usageEpoch().Add(45*time.Second)), record.WindowEnd)
		assert.Equal(t, stamp(usageEpoch().Add(30*time.Second)), record.LastUsed)
	}
}

// Without an exporter of usage records nothing is counted, nothing is made, and a request is the one it was.
func TestUsage_WithoutAnExporter(t *testing.T) {
	t.Parallel()

	rig := newV2With(t, &v2Options{flags: loadtest.ManyFlagsYAML(2)})

	status, _, _ := bulkPost(t, rig, tenantKey, plainBody, "")
	assert.Equal(t, http.StatusOK, status)

	status, _, _ = do(t, http.MethodPost, rig.url+pathOFREPOne+"flag-0", userCtx, keyHeader(tenantKey))
	assert.Equal(t, http.StatusOK, status)

	stats := rig.core.Usage().Stats()
	assert.False(t, stats.Enabled)
	assert.Zero(t, stats.Pending, "the counters do not grow")
	assert.Zero(t, rig.core.Status().Events.Usage)
}

// serveMixed sends the request of one of the three kinds through the handler of the rig, without a socket: a bulk
// request that holds the tag, a request for every flag, a single evaluation.
func (u *usageRig) serveMixed(tb testing.TB, kind int, list, tag string) {
	tb.Helper()

	path, body, headers := pathOFREPBulk, list, keyHeader(tenantKey)

	switch kind {
	case 0:
		headers.Set("If-None-Match", tag)
	case 1:
		path, body = pathAllFlags, allFlagsBody
	default:
		path, body = pathOFREPOne+"flag-2", userCtx
	}

	req := httptest.NewRequestWithContext(tb.Context(), http.MethodPost, path, strings.NewReader(body))
	maps.Copy(req.Header, headers)

	rec := httptest.NewRecorder()
	u.handler.ServeHTTP(rec, req)

	want := http.StatusOK
	if kind == 0 {
		// the request holds the tag of the answer: it is the 304 that counts here
		want = http.StatusNotModified
	}

	assert.Equal(tb, want, rec.Code)
}

// addMixed adds what a request of the kind of serveMixed counts: the two flags of the list, every flag, or one flag.
func addMixed(want map[string]int64, kind int) {
	if kind != 2 {
		want[keyFlag0]++
		want[keyFlag1]++
	}

	if kind != 0 {
		want[keyFlag2]++
	}
}

// Many requests of every route while windows end: the counts of all the windows add up to the number of answers times
// the flags of each, with none lost and none counted twice across the swap of the counters.
func TestUsage_ConcurrentAnswersWhileWindowsEnd(t *testing.T) {
	t.Parallel()

	const (
		workers  = 6
		requests = 120
		kinds    = 3
	)

	rig := newUsageRig(t, loadtest.ManyFlagsYAML(3))
	list := bulkList("flag-0", "flag-1")

	status, header, _ := bulkPost(t, rig.v2, tenantKey, list, "")
	require.Equal(t, http.StatusOK, status)

	tag := header.Get("ETag")
	require.NotEmpty(t, tag, "the warm-up answer has a tag")

	var (
		serving sync.WaitGroup
		windows sync.WaitGroup
		stop    = make(chan struct{})
	)

	// the windows end while the requests come
	windows.Go(func() {
		for window := 1; ; window++ {
			select {
			case <-stop:
				return
			case rig.ticks <- usageEpoch().Add(time.Duration(window) * time.Second):
			}
		}
	})

	for worker := range workers {
		serving.Go(func() {
			for i := range requests {
				rig.serveMixed(t, (worker+i)%kinds, list, tag)
			}
		})
	}

	serving.Wait()
	close(stop)
	windows.Wait()

	ctx, cancel := context.WithTimeout(t.Context(), waitBound)
	defer cancel()

	_, err := rig.core.DrainEvents(ctx)
	require.NoError(t, err)

	want := map[string]int64{keyFlag0: 1, keyFlag1: 1, keyFlag2: 0} // the first 200 counted the two flags of the list

	for worker := range workers {
		for i := range requests {
			addMixed(want, (worker+i)%kinds)
		}
	}

	got := map[string]int64{}
	records := 0

	deadline := time.NewTimer(waitBound)
	defer deadline.Stop()

	// the exporter has every record the ledger counted as taken: wait for them rather than read a snapshot of the queue
	for int64(records) < rig.core.Usage().Stats().Queued {
		select {
		case record := <-rig.usage.got:
			got[record.FlagSet+"/"+record.Key] += record.Count
			records++
		case <-deadline.C:
			require.FailNow(t, "a usage record did not reach the exporter", "got %d", records)
		}
	}

	assert.Equal(t, want, got, "the records of every window add up to the answers")
	assert.Equal(t, int64(records), rig.core.Usage().Stats().Queued, "every record that was made reached the exporter")
	assert.Zero(t, rig.core.Usage().Stats().Pending, "nothing is left in the counters")
}

// The usage of the public flag set (keyless requests count under its name) is looked up by that name: the ops routes
// need the flag keys of the set to list the flags that were never used.
func TestUsage_PublicFlagSetKeysAreFound(t *testing.T) {
	t.Parallel()

	rig := newUsageRig(t, loadtest.ManyFlagsYAML(2))
	rig.sets = append(rig.sets, flagspec.FlagSet{Name: "keyless", Sources: []string{flagsObject}})
	rig.publish(t)
	rig.poll(t)

	adapter := corehttp.NewAdapter(rig.core)
	both := []string{keyZero, keyOne}

	tests := []struct {
		name     string
		flagSet  string
		wantKeys []string
		wantOK   bool
	}{
		{name: "the public flag set", flagSet: flagruntime.PublicName, wantKeys: both, wantOK: true},
		{name: "a flag set with a key", flagSet: setName, wantKeys: both, wantOK: true},
		{name: "unknown", flagSet: "nope"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			keys, ok := adapter.FlagKeys(tt.flagSet)
			assert.Equal(t, tt.wantOK, ok)
			assert.Equal(t, tt.wantKeys, keys)
		})
	}
}
