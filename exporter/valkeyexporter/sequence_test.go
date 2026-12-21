package valkeyexporter_test

import (
	"context"
	"fmt"
	"log/slog"
	"math/rand/v2"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/exporter"
	"github.com/blackbirdworks/semaphore/exporter/valkeyexporter"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
	"github.com/blackbirdworks/semaphore/testhelpers/valkeyfake"
)

// The sequence test drives one exporter through random steps (exports, flushes with one fault, clock moves, evictions
// by the queue) and compares the server with a model: the sum of the counts exported for each key. A failure prints the
// seed and the steps, so that the sequence can be replayed as a row of a table test.
const (
	sequenceSeeds = 500
	sequenceSteps = 40
	// clockBudget keeps the clock inside the hourly retention of the records; it is longer than the age after which an
	// absent marker no longer settles an attempt, so that a sequence can cross it.
	clockBudget = 3 * time.Hour
)

const (
	faultNone        fault = "none"
	faultRefused     fault = "refused"
	faultPermanent   fault = "permanent"
	faultLostApplied fault = "lost-applied"
	faultLostAbsent  fault = "lost-absent"
	faultReadFails   fault = "read-fails"
	faultReadSlow    fault = "read-slow"
)

type fault string

// flakyReads is a client whose reads fail while mode is set: 1 like a broken connection, 2 like a missed deadline.
type flakyReads struct {
	valkey.Client

	mode *atomic.Int32
}

// sequence is one run: the exporter, the queue of the manager and the model.
type sequence struct {
	t      *testing.T
	exp    *valkeyexporter.Exporter
	fake   *valkeyfake.Store
	clk    *stepClock
	reads  *atomic.Int32
	logs   *slogutil.ObservedLogs
	logger *slog.Logger
	rng    *rand.Rand
	// acls draws the steps of the permissions apart from rng, so that the other steps of a seed do not depend on them.
	acls     *rand.Rand
	queue    []exporter.ExportableEvent
	exported map[string]int64
	steps    []string
	// Invariants of markerDenied and unsettled, kept in step by flush: (1) a lost answer of an applied set is never drawn
	// while markerDenied is set or the exporter reports the marker refused, and (2) the permissions are never taken
	// away while unsettled is set or the fake holds a pending lost answer. unsettled is set when a lost-applied fault
	// is armed and cleared by the first flush that returns with no pending answer; markerDenied is set by a permission
	// step and cleared by the step that allows the commands again. The two never both allow the residual blind retry.
	//
	// markerDenied is set while the user may not run SET (refused when queued or when EXEC runs it) or GET: the exporter
	// runs without markers, and a lost answer of an applied set is then repeated blind, a documented residual
	// (TestExporter_Export_MarkerSetRefusedAtExecWithLostAnswer, TestExporter_Export_MarkerGetRefused). The generator
	// never combines the two.
	markerDenied bool
	// unsettled is set while a lost answer has not been settled by a flush that returned: the permissions are not
	// taken away then, or the exporter could not read the marker that proves the set applied.
	unsettled bool
	// unconfirmed is set once the exporter gave up counts that may be on the server (a set dropped at the cap with an
	// unconfirmed attempt, or an attempt whose absent marker was too old to prove anything): the server may then hold
	// more than the exact balance.
	unconfirmed bool
	// evicted is the sum of the counts of the records that the queue evicted: the manager counts them, not the
	// exporter, so the balance may miss them (when they were not on the server yet) and never exceeds the exported.
	evicted int64
}

func (c flakyReads) Do(ctx context.Context, cmd valkey.Completed) valkey.ValkeyResult {
	switch c.mode.Load() {
	case 1:
		dead, cancel := context.WithCancel(ctx)
		cancel()

		return c.Client.Do(dead, cmd)
	case 2:
		dead, cancel := context.WithDeadline(ctx, time.Unix(0, 0))
		defer cancel()

		return c.Client.Do(dead, cmd)
	}

	return c.Client.Do(ctx, cmd)
}

func newSequence(t *testing.T, seed uint64) *sequence {
	t.Helper()

	clk := &stepClock{}
	store, fake := fakeEnvAt(t, clk.now)
	reads := &atomic.Int32{}
	logger, logs := slogutil.NewObserver(-8)
	seq := &sequence{
		t: t, fake: fake, clk: clk, reads: reads, logs: logs, exported: map[string]int64{},
		logger: logger, rng: rand.New(rand.NewPCG(seed, seed^0x9e3779b9)),
		acls: rand.New(rand.NewPCG(seed^0x51ed270b, seed)),
	}

	seq.exp = hourOnly(env{dial: func() (valkey.Client, error) {
		client, err := store.dial()
		if err != nil {
			return nil, err
		}

		return flakyReads{Client: client, mode: reads}, nil
	}})
	seq.exp.Now = seq.clk.now
	// the buckets outlive the pauses of the clock, so that the model can read what the server holds
	seq.exp.HourlyRetention = 24 * time.Hour

	if seed%3 == 0 {
		seq.exp.MaxRemembered = 6
	}

	//nolint:errcheck // best-effort cleanup in test teardown
	t.Cleanup(func() { _ = seq.exp.Close() })

	return seq
}

func (s *sequence) step(text string) { s.steps = append(s.steps, text) }

func (s *sequence) export() {
	set := fmt.Sprintf("s%d", s.rng.IntN(3))
	used := now().Add(-time.Minute)

	for range 1 + s.rng.IntN(3) {
		flag, count := fmt.Sprintf("f%d", s.rng.IntN(2)), int64(1+s.rng.IntN(5))
		s.queue = append(s.queue, usage(set, flag, count, used))
		s.exported[set+"/"+flag] += count

		s.step(fmt.Sprintf("export %s/%s=%d", set, flag, count))
	}
}

func (s *sequence) advance() {
	span := time.Duration(1+s.rng.IntN(150)) * time.Second
	if s.rng.IntN(8) == 0 {
		// a long pause (an outage): longer than the age after which an absent marker settles nothing, and than its TTL
		span = time.Duration(60+s.rng.IntN(80)) * time.Minute
	}

	if time.Duration(s.clk.moved.Load())+span > clockBudget {
		return
	}

	s.clk.advance(span)
	s.step("advance " + span.String())
}

// acl changes the permissions of the user of the exporter: the marker SET refused when queued, refused when EXEC runs
// it, GET refused, or everything allowed again.
func (s *sequence) acl() {
	choice := s.acls.IntN(4)
	if choice < 3 && (s.unsettled || s.fake.Pending() > 0) {
		// a lost answer is still to be settled or armed: taking the markers away now is the documented residual
		return
	}

	switch choice {
	case 0:
		s.fake.Deny(denySet, "SET")
		s.markerDenied = true

		s.step("refuse the marker SET at queue time")
	case 1:
		s.fake.DenyAtExec(denySet, "SET")
		s.markerDenied = true

		s.step("refuse the marker SET at EXEC")
	case 2:
		s.fake.Deny(denyGet, "GET")
		s.markerDenied = true

		s.step("refuse GET")
	default:
		s.fake.Allow("SET", "GET")

		s.markerDenied = false

		s.step("allow SET and GET again")
	}
}

func (s *sequence) evict() {
	if len(s.queue) == 0 {
		return
	}

	if rec, ok := s.queue[0].(*exporter.UsageEvent); ok {
		s.evicted += rec.Count
	}

	s.queue = s.queue[1:]
	s.step("evict the oldest record")
}

// arm sets up the fault of the next flush.
func (s *sequence) arm(kind fault, skip int) {
	switch kind {
	case faultRefused:
		s.fake.InjectQueueReply("LOADING the dataset is loading", 0)
	case faultPermanent:
		s.fake.InjectQueueReply("NOPERM no permissions to run the 'hincrby' command", 0)
	case faultLostApplied:
		s.fake.InjectLostExec(true, skip)
	case faultLostAbsent:
		s.fake.InjectLostExec(false, skip)
	case faultReadFails:
		s.reads.Store(1)
	case faultReadSlow:
		s.reads.Store(2)
	case faultNone:
	}
}

// flush runs one export with one fault for the next transaction and gives the queue back as the manager does: a nil
// answer consumes it, an error keeps it.
func (s *sequence) flush(kind fault) {
	skip := s.rng.IntN(2)

	if kind == faultLostApplied && (s.markerDenied || s.exp.MarkerRefused()) {
		// the documented residual: without a marker, an applied set whose answer was lost is sent again
		kind = faultLostAbsent
	}

	s.arm(kind, skip)

	s.step(fmt.Sprintf("flush %d records, fault %s skip %d", len(s.queue), kind, skip))

	if kind == faultLostApplied || kind == faultLostAbsent {
		s.unsettled = true
	}

	err := s.exp.Export(logctx.With(s.t.Context(), s.logger), s.queue)

	s.reads.Store(0)

	if s.fake.Pending() > 0 {
		// a flush that sent no transaction (a read that failed, a set held back) leaves the fault for the next one
		s.step("the fault stays armed for the next transaction")
	}

	if err == nil {
		s.queue = nil
		s.unsettled = s.fake.Pending() > 0
	}

	for _, entry := range s.logs.FilterMessageSnippet("drops the counts of").All() {
		//nolint:errcheck // optional type assertion in test fake or helper
		if n, _ := entry.ContextMap()["unconfirmed_sets"].(int64); n > 0 {
			s.unconfirmed = true
		}
	}
}

func (s *sequence) server() (map[string]int64, int64) {
	out := map[string]int64{}

	var sum int64

	for key := range s.exported {
		set, flag, _ := strings.Cut(key, "/")
		hash, _ := s.fake.Hash(hourKey("p", set, hourOf(now().Add(-time.Minute))))
		out[key] = hash[flag]
		sum += hash[flag]
	}

	return out, sum
}

// check is the invariant: the server never holds a count that was not exported, and what it holds plus what the
// exporter gave up is everything exported once nothing is queued (at least that much when a set was dropped unread).
func (s *sequence) check(final bool) {
	s.t.Helper()

	held, sum := s.server()

	var exported int64

	for key, want := range s.exported {
		exported += want

		s.expectf(held[key] <= want, "counted twice: %s holds %d of %d", key, held[key], want)
	}

	balance := sum + s.exp.Dropped()
	idle := final || len(s.queue) == 0

	switch {
	case s.unconfirmed:
		// a count that may be on the server was also given up: more than the exact balance, never less than what the
		// queue did not evict
		s.expectf(!idle || balance >= exported-s.evicted, "lost silently: %d of %d", balance, exported)
	case idle:
		// every count is on the server, given up by the exporter, or evicted by the queue (which counts it itself)
		s.expectf(balance <= exported, "server plus dropped is %d, exported %d", balance, exported)
		s.expectf(balance >= exported-s.evicted, "server plus dropped is %d, exported %d, evicted %d",
			balance, exported, s.evicted)
	default:
		s.expectf(balance <= exported, "server plus dropped is %d, exported %d", balance, exported)
	}
}

func (s *sequence) expectf(ok bool, format string, args ...any) {
	s.t.Helper()

	if !ok {
		require.Fail(s.t, fmt.Sprintf(format, args...), "steps of this run, to replay as a table row:\n%s",
			strings.Join(s.steps, "\n"))
	}
}

// drain runs fault-free flushes until the queue is empty.
func (s *sequence) drain() {
	s.fake.Allow("SET", "GET")

	for range 20 {
		if len(s.queue) == 0 {
			break
		}

		s.clk.advance(time.Second)
		s.flush(faultNone)
	}

	s.expectf(len(s.queue) == 0, "the queue never emptied")
}

func TestExporter_Export_RandomSequencesMatchTheModel(t *testing.T) {
	t.Parallel()

	for seed := range uint64(sequenceSeeds) {
		t.Run(fmt.Sprintf("seed %d", seed), func(t *testing.T) {
			t.Parallel()

			seq := newSequence(t, seed)
			faults := []fault{
				faultNone, faultRefused, faultPermanent, faultLostApplied, faultLostAbsent,
				faultReadFails, faultReadSlow,
			}

			for range sequenceSteps {
				if seq.acls.IntN(8) == 0 {
					seq.acl()
				}

				switch pick := seq.rng.IntN(12); {
				case pick < 4:
					seq.export()
				case pick < 10:
					if len(seq.queue) > 0 {
						seq.flush(faults[seq.rng.IntN(len(faults))])
					}
				case pick == 10 || seed%4 != 0:
					seq.advance()
				default:
					seq.evict()
				}

				seq.check(false)
			}

			seq.drain()
			seq.check(true)
		})
	}
}
