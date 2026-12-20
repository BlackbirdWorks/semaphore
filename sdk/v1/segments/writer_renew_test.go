package segments_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"slices"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/segmentstest"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

const lockVIP = "LOCK vip"

// slowSource is an input that takes a long time: each record moves the clock.
type slowSource struct {
	ctl  *clocktest.Control
	line *keeperLine
	ids  []string
	step time.Duration
	wait bool // wait for each renewal that a tick causes
	// twice sends two ticks for a record: the second is taken only after the keeper has dealt with the first
	twice bool
	// loses tells that the second renewal of a record finds the lock lost: the second tick is then followed until the
	// keeper ended, because the report of that renewal comes before the keeper has noted the loss
	loses bool
}

// keeperLine drives the keeper of a writer: a tick is sent to it, and the call waits until the renewal that the tick
// caused has been applied (when the renewals are followed: see followRenewals).
type keeperLine struct {
	ticks   chan time.Time
	renewed chan struct{}
	gone    chan struct{} // closed when the keeper ended
	once    sync.Once
}

// firstLockUncertain answers the first try of the lock with a failure that may hide a taken lock, and the next with
// a read-only refusal.
type firstLockUncertain struct {
	store.Store

	locks int
}

func newKeeperLine() *keeperLine {
	return &keeperLine{ticks: make(chan time.Time), renewed: make(chan struct{}, 16), gone: make(chan struct{})}
}

// ctx is the context of the calls of the writer: the ticks of the keeper come from the line, and its stop function
// tells that the keeper ended.
func (l *keeperLine) ctx(t *testing.T) context.Context {
	t.Helper()

	return segmentstest.WithTicker(instantCtx(t), func(time.Duration) (<-chan time.Time, func()) {
		return l.ticks, func() { l.once.Do(func() { close(l.gone) }) }
	})
}

// followRenewals reports each applied renewal of the store, and runs extra (another writer that takes the lock, say)
// before the report.
func (l *keeperLine) followRenewals(mem *segmentstest.Memory, extra func()) {
	mem.AfterCall("RENEW", func() {
		if extra != nil {
			extra()
		}

		l.renewed <- struct{}{}
	})
}

// tickToEnd sends one tick that the keeper answers by ending (it finds the lock lost), and waits until it ended: the
// report of the renewal that follows comes from the store, before the keeper has noted the loss.
func (l *keeperLine) tickToEnd() {
	select {
	case l.ticks <- time.Time{}:
	case <-l.gone:
	}

	<-l.gone
}

// tick sends one tick; with wait it also waits for the renewal that follows.
func (l *keeperLine) tick(wait bool) {
	if l == nil {
		return
	}

	select {
	case l.ticks <- time.Time{}:
	case <-l.gone:
		return
	}

	if wait {
		select {
		case <-l.renewed:
		case <-l.gone:
		}
	}
}

func (s *slowSource) Next() (segmentadmin.Record, error) {
	if len(s.ids) == 0 {
		return segmentadmin.Record{}, io.EOF
	}

	s.ctl.StepElapsed(s.step)
	s.line.tick(s.wait)

	switch {
	case s.twice && s.loses:
		s.line.tickToEnd()
	case s.twice:
		s.line.tick(s.wait) // the second send is taken only when the keeper ended the first renewal
	}

	id := s.ids[0]
	s.ids = s.ids[1:]

	return segmentadmin.Record{ID: id}, nil
}

// TestWriter_lockRenewedDuringLongReads: a call whose input takes longer than the life of the lock renews the lock
// while it reads, so that it keeps it, and it counts one lock call for each third of the life that
// passed. The clock is driven by the test (the test runs alone in a child process).
func TestWriter_lockRenewedDuringLongReads(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, ctl *clocktest.Control) {
		t.Helper()

		mem := segmentstest.NewMemory()
		line := newKeeperLine()
		line.followRenewals(mem, nil)

		writer := newWriter(t, mem, segments.WithLockTTL(time.Minute), segments.WithSwapShare(0))

		src := &slowSource{
			ctl: ctl, line: line, wait: true, ids: []string{"a", "b", "c", "d"}, step: 25 * time.Second,
		}

		rep, err := writer.SetFrom(line.ctx(t), segVIP, stream(src))
		require.NoError(t, err)

		assert.Equal(t, int64(4), rep.Added)

		locks, renews := 0, 0

		for _, call := range mem.Calls() {
			switch call {
			case lockVIP:
				locks++
			case "RENEW vip":
				renews++
			}
		}

		// 100 seconds of reading with a life of a minute: taken once, renewed at each tick of the keeper
		assert.Equal(t, [2]int{1, 4}, [2]int{locks, renews})
		assert.Equal(t, segments.DefaultLockTTL, time.Minute)
	})
}

func TestWriter_lockLostDuringLongReads(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, ctl *clocktest.Control) {
		t.Helper()

		mem := segmentstest.NewMemory()
		line := newKeeperLine()
		writer := newWriter(t, mem, segments.WithLockTTL(time.Minute), segments.WithSwapShare(0))
		src := &slowSource{ctl: ctl, line: line, wait: true, ids: []string{"a", "b", "c"}, step: 25 * time.Second}

		line.followRenewals(mem, func() {
			mem.Expire(refOf(segVIP)) // the life ended, and another writer took the lock
			mem.Hold(refOf(segVIP), otherToken)
		})

		_, err := writer.SetFrom(line.ctx(t), segVIP, stream(src))
		require.ErrorIs(t, err, segments.ErrLockLost)
		assert.Empty(t, mem.Members(refOf(segVIP)))
	})
}

// otherWriterTakesAndLeaves is what happens in the stall of the first writer: its lock ended, another writer took the
// lock, added a member and released it. nobody is true for a stall in which no other writer came.
func otherWriterTakesAndLeaves(t *testing.T, mem *segmentstest.Memory, nobody bool) func() {
	t.Helper()

	return func() {
		ref := refOf(segVIP)

		mem.Expire(ref)

		if nobody {
			return
		}

		held, err := mem.Lock(instantCtx(t), ref, otherToken, time.Minute)
		require.NoError(t, err)
		require.True(t, held)

		_, applied, err := mem.Apply(instantCtx(t), ref, &store.Change{
			Token: otherToken, Batches: [][]string{{"x"}}, TTL: time.Minute,
		})
		require.NoError(t, err)
		require.True(t, applied)
		require.NoError(t, mem.Unlock(instantCtx(t), ref, otherToken))
	}
}

// strictRenewRow runs one row of the strict renewal: a lock that ended is not taken again by the renewal, whether
// another writer came in between (and changed the members, and left) or nobody did: the call has read members that may
// be stale, so it ends with ErrLockLost, applies nothing of its diff, and leaves what the other writer wrote. Each row
// is a top-level test of its own because the clock is driven in a child process.
func strictRenewRow(t *testing.T, nobody bool, wantMembers []string) {
	t.Helper()

	clocktest.Isolated(t, func(t *testing.T, ctl *clocktest.Control) {
		t.Helper()

		mem := segmentstest.NewMemory()
		line := newKeeperLine()
		writer := newWriter(t, mem, segments.WithLockTTL(time.Minute), segments.WithSwapShare(0))
		src := &slowSource{ctl: ctl, line: line, wait: true, ids: []string{"a", "b", "c", "d"}, step: 25 * time.Second}

		line.followRenewals(mem, otherWriterTakesAndLeaves(t, mem, nobody))

		rep, err := writer.SetFrom(line.ctx(t), segVIP, stream(src))
		require.ErrorIs(t, err, segments.ErrLockLost)
		assert.Equal(t, wantMembers, mem.Members(refOf(segVIP)))
		assert.Zero(t, rep.Added)
	})
}

func TestWriter_renewIsStrictAfterTakeOver(t *testing.T) {
	t.Parallel()

	strictRenewRow(t, false, []string{"x"})
}

func TestWriter_renewIsStrictWhenNobodyCame(t *testing.T) {
	t.Parallel()

	strictRenewRow(t, true, []string{})
}

// TestWriter_swapNeverTakesAnEndedLock: the swap of a snapshot set rests on the members that the call read. When the
// lock ended in the stall between the mark and the swap, the swap is refused with ErrLockLost and nothing of the stale
// list is applied, whether another writer came in between (and added a member, and left) or nobody did. The pending
// mark of the call stays for the next writer or Bump, and nobody is told.
func TestWriter_swapNeverTakesAnEndedLock(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		wantMembers []string
		nobody      bool
	}{
		{name: "another writer added a member and left", wantMembers: []string{"a", "b", "x"}},
		{name: "nobody came", nobody: true, wantMembers: []string{"a", "b"}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			mem.Seed(refOf(segVIP), "a", "b")

			writer := newWriter(t, mem, segments.WithSwapShare(0.5))

			mem.AfterCall("SETPENDING", otherWriterTakesAndLeaves(t, mem, tt.nobody))

			rep, err := writer.Set(instantCtx(t), segVIP, []string{"a", "c"})
			require.ErrorIs(t, err, segments.ErrLockLost)

			members := mem.Members(refOf(segVIP))
			slices.Sort(members)

			assert.Equal(t, tt.wantMembers, members, "nothing of the stale list was applied")
			assert.False(t, rep.Swapped)
			assert.Empty(t, mem.Version(vipVersion), "nobody was told")
			assert.NotEmpty(t, mem.Hash(vipMeta)["pending"], "the mark stays for the next writer")
			assert.NotContains(t, mem.Calls(), metaVIP)
			assert.Contains(t, mem.Calls(), replaceVIP, "the store refused the swap itself: no renewal call came first")
		})
	}
}

// TestWriter_renewFailureWithoutAnAnswer: a renewal of the keeper that fails with the network (no answer about the
// lock) is tried again at the next tick and the call goes on: the writes are fenced by the token. The call cannot prove
// that it held the lock all the time, so it raises the version only, leaves the layout, mode and count of the record
// and its own pending mark, and releases the lock by token.
func TestWriter_renewFailureWithoutAnAnswer(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, ctl *clocktest.Control) {
		t.Helper()

		mem := segmentstest.NewMemory()
		ref := refOf(segVIP)

		mem.PlantMeta(vipMeta, &store.MetaWrite{
			UpdatedAt: time.Unix(1, 0).UTC(), Layout: store.LayoutSet, Mode: modeSnapshot, Members: 5, HasMembers: true,
		})

		before := mem.Hash(vipMeta)

		line := newKeeperLine()
		writer := newWriter(
			t, mem, segments.WithLockTTL(time.Minute), segments.WithSwapShare(0), segments.WithBatchSize(1),
			segments.WithPipeline(1),
		)
		src := &slowSource{ctl: ctl, line: line, twice: true, ids: []string{"a", "b", "c"}, step: 25 * time.Second}

		mem.Fail("RENEW", 1) // the first renewal

		_, err := writer.AddFrom(line.ctx(t), segVIP, stream(src))
		require.NoError(t, err)
		require.NotErrorIs(t, err, segments.ErrLockLost)

		assert.Equal(t, []string{"a", "b", "c"}, mem.Members(ref), "the call went on after the failed renewal")

		after := mem.Hash(vipMeta)
		pending := after["pending"]
		delete(after, "pending")

		assert.NotEmpty(t, after["epoch"], "the write that could not prove its lock still gives the record an identity")
		delete(after, "epoch")

		assert.NotEmpty(t, pending, "the mark of the call stays: it could not prove that it was the owner")
		assert.Equal(t, "2", after["version"], "the version moved")
		assert.NotEqual(t, before["updatedAt"], after["updatedAt"])

		after["version"], after["updatedAt"] = before["version"], before["updatedAt"]
		assert.Equal(t, before, after, "layout, mode and count are as they were")
		assert.False(t, mem.Held(ref), "the lock was released by token")
	})
}

// TestWriter_lockLostAtTheFirstBatch: a lock that another writer took before the first batch was written leaves the
// call with ErrLockLost alone (nothing landed, so it is not partial); a lock lost after a batch landed is ErrLockLost
// inside ErrPartial, with the members that were confirmed.
func TestWriter_lockLostAtTheFirstBatch(t *testing.T) {
	t.Parallel()

	tests := []struct {
		after       string
		wantMembers []string
		wantPartial bool
	}{
		{after: "SETPENDING", wantMembers: []string{}, wantPartial: false},
		{after: "APPLY", wantMembers: []string{"a"}, wantPartial: true},
	}

	for _, tt := range tests {
		t.Run(tt.after, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			writer := newWriter(t, mem, segments.WithSwapShare(0), segments.WithBatchSize(1), segments.WithPipeline(1),
				segments.WithConcurrency(1))

			mem.AfterCall(tt.after, func() { mem.Hold(refOf(segVIP), otherToken) })

			_, err := writer.Add(instantCtx(t), segVIP, []string{"a", "b"})
			require.ErrorIs(t, err, segments.ErrLockLost)
			assert.Equal(t, tt.wantPartial, errors.Is(err, segments.ErrPartial))
			assert.Equal(t, tt.wantMembers, mem.Members(refOf(segVIP)))
		})
	}
}

// TestWriter_lockLostAtTheEnd: the lock is found lost at the very end of a call that has nothing to write. The call
// returns ErrLockLost, never success: what it read may be stale.
func TestWriter_lockLostAtTheEnd(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr     error
		name        string
		wantWrites  []string
		ids         []string
		wantChanged int64
	}{
		{
			name: "the input equals the members", ids: []string{"a"}, wantErr: segments.ErrLockLost,
			wantWrites: []string{}, wantChanged: 0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			clocktest.Isolated(t, func(t *testing.T, ctl *clocktest.Control) {
				t.Helper()

				mem := segmentstest.NewMemory()
				mem.Seed(refOf(segVIP), "a")

				line := newKeeperLine()
				writer := newWriter(t, mem, segments.WithLockTTL(time.Minute), segments.WithSwapShare(0))
				src := &slowSource{
					ctl: ctl, line: line, wait: true, twice: true, loses: true, ids: tt.ids, step: 25 * time.Second,
				}

				line.followRenewals(mem, func() {
					mem.Expire(refOf(segVIP))
					mem.Hold(refOf(segVIP), otherToken)
				})

				rep, err := writer.SetFrom(line.ctx(t), segVIP, stream(src))
				require.ErrorIs(t, err, tt.wantErr)
				assert.Equal(t, tt.wantChanged, rep.Added+rep.Removed)
				assert.Equal(t, tt.wantWrites, nonNilStrings(writeCalls(mem)), "nothing was written")
			})
		})
	}
}

func nonNilStrings(in []string) []string {
	if in == nil {
		return []string{}
	}

	return in
}

func (f *firstLockUncertain) Lock(context.Context, *store.Ref, string, time.Duration) (bool, error) {
	f.locks++

	if f.locks == 1 {
		return false, segmentstest.ErrInjected
	}

	return false, fmt.Errorf("lock: %w", segments.ErrReadOnly)
}

// TestWriter_uncertainLockThenReadOnlyKeepsTheCleanup: the first try of the lock got no answer, so the lock may be
// taken: the call releases it by its token even though the second try was refused as read-only.
func TestWriter_uncertainLockThenReadOnlyKeepsTheCleanup(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr     error
		name        string
		ids         []string
		wantCalls   []string
		wantMembers []string
		wantLocks   int
	}{
		{
			name: "a set", ids: []string{"a"}, wantErr: segments.ErrReadOnly, wantLocks: 2,
			wantCalls: []string{"UNLOCK vip"}, wantMembers: []string{},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			mem := segmentstest.NewMemory()
			backend := &firstLockUncertain{Store: mem}
			writer := newWriter(t, backend)

			_, err := writer.Set(instantCtx(t), segVIP, tt.ids)
			require.ErrorIs(t, err, tt.wantErr)
			assert.Equal(t, tt.wantLocks, backend.locks)
			assert.Equal(t, tt.wantCalls, mem.Calls(), "released by token, nothing else touched")
			assert.Equal(t, tt.wantMembers, nonNilStrings(mem.Members(refOf(segVIP))))
		})
	}
}
