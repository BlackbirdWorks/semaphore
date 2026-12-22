package segmenttest

import (
	"context"
	"iter"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/segmentpending"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
	"github.com/blackbirdworks/semaphore/pkgs/ctxwait"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments"
	"github.com/blackbirdworks/semaphore/sdk/v1/segments/store"
)

// lockTTL is the life of the lock of a writer in the rows of [RunLockExpiry].
const (
	lockTTL = 90 * time.Second
	// shortTTL is the life of a lock that a row takes by hand, shorter than the configured one so that a renewal shows.
	shortTTL = 10 * time.Second
	// expiryBound is how long the row of the dropped lock waits for the server's clock; poll is the pause between asks.
	expiryBound = 10 * time.Second
	poll        = 100 * time.Millisecond
	// lifeTolerance is how far apart two locks may be that were taken a few milliseconds apart for the same ttl, as
	// they are read in one transaction of the server. The rows compare a lock with a reference taken for a known ttl
	// and never with a number of milliseconds of the server's wall clock (which a host can step: a Redis in a
	// container on a WSL2 host once answered 9084 ms for a key set for 1000 ms). What the rows prove is the order of
	// magnitude of the life: a lock with the default of an hour, or with no expiry, differs from a minute by far more
	// than this.
	lifeTolerance = 20 * time.Second
	// readings is the lock under test and its reference; halfway splits a difference of ttls in two.
	readings = 2
	halfway  = 2
)

// reference is a lock that a row takes by hand for a known ttl on a segment of its own, as the yardstick of the life of
// the lock under test: both are read in one transaction of the server.
type reference struct {
	key string
}

// lifeSource gives the ids that it holds and, when the call first reads it (under the lock), checks the life of the
// lock key.
type lifeSource struct {
	check func()
	ids   []string
}

// lockWriter is a writer of one segment under a key of its own, and the key of its lock.
func lockWriter(
	t *testing.T, backend store.Store, ttl time.Duration, mode segments.Mode, layout store.Layout,
) (*segments.Writer, *store.Ref, string) {
	t.Helper()

	ref := refOf(t, layout)
	ref.Key = "lock:{" + ref.Name + "}"

	if layout == store.LayoutKeys {
		ref.Key = "lock:{" + ref.Name + "}:"
	}

	keys, err := segmentadmin.ImportKeys(ref.Key, "")
	require.NoError(t, err)

	versionKey := ""
	if mode == segments.ModeSnapshot {
		versionKey = "lock:" + ref.Name + ":version"
	}

	var opts []segments.Option
	if ttl > 0 { // zero: the default life
		opts = append(opts, segments.WithLockTTL(ttl))
	}

	writer, err := segments.New(backend, []segments.Definition{{
		Name: ref.Name, Key: ref.Key, Mode: mode, Layout: layout, VersionKey: versionKey,
	}}, opts...)
	require.NoError(t, err)

	return writer, ref, keys.Lock
}

// RunLockExpiry pins, on a real server (realTime) or an emulated one, that the lock of a writer always expires: it is
// taken with an expiry in the step that takes it and renewed by every batch, a call that holds it shows a life above
// zero that matches a lock taken for the same ttl (both read in one transaction of the server, never against a number
// of milliseconds of its wall clock), a writer that takes it and is dropped without releasing it blocks the next
// writer at once with [segments.ErrWriterRunning] (no wait) and no longer once the ttl has passed, and a ttl of zero or
// below is refused. The row of the dropped lock waits for the server's own clock for about a second: it is the one
// row that runs in real time.
func RunLockExpiry(t *testing.T, newStore func(t *testing.T) (store.Store, Raw), realTime bool) {
	t.Helper()

	t.Run("a call that changes holds a lock with a life", func(t *testing.T) {
		t.Parallel()

		runLockInCall(t, newStore)
	})

	t.Run("the default life of the lock is one minute", func(t *testing.T) {
		t.Parallel()

		runLockDefault(t, newStore)
	})

	t.Run("a batch renews the life of the lock", func(t *testing.T) {
		t.Parallel()

		runLockRenewed(t, newStore)
	})

	t.Run("a renewal never shortens the lock", func(t *testing.T) {
		t.Parallel()

		runLockNeverShortened(t, newStore)
	})

	t.Run("a lock that is dropped blocks the next writer at once and ends by its ttl", func(t *testing.T) {
		t.Parallel()

		runLockDropped(t, newStore, realTime)
	})

	t.Run("a ttl of zero or below is refused", func(t *testing.T) {
		t.Parallel()

		backend, _ := newStore(t)

		for _, ttl := range []time.Duration{0, -time.Second, time.Millisecond} {
			_, err := segments.New(backend, []segments.Definition{{Name: "x"}}, segments.WithLockTTL(ttl))
			require.ErrorIs(t, err, segments.ErrBadOptions, ttl.String())
		}
	})
}

// RunLockHealed pins that a lock key that has no expiry (a key written outside the scripts, or by a bug) is given one
// by the next call of its holder: the renewal and a batch (the lease of the call) both set it to about the ttl of the
// call, read against a reference taken for the same ttl, so a lock that never ends is not left immortal. It needs a
// [Raw] that can set a string key, so a store whose lock is not a key (DynamoDB) does not run it.
func RunLockHealed(t *testing.T, newStore func(t *testing.T) (store.Store, Raw)) {
	t.Helper()

	tests := []struct {
		name  string
		batch bool // the call is a batch; else a renewal
	}{
		{name: "a renewal gives it an expiry", batch: false},
		{name: "a batch gives it an expiry", batch: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			backend, raw := newStore(t)
			_, ref, lockKey := lockWriter(t, backend, lockTTL, segments.ModeSnapshot, store.LayoutSet)
			ctx := t.Context()

			owner := ref.Name + "-owner"
			reference := newReference(ctx, t, backend, store.LayoutSet, ref, lockTTL)

			require.NoError(t, raw.Set(ctx, lockKey, owner)) // the holder's token, and no expiry

			millis, err := raw.PTTL(ctx, lockKey)
			require.NoError(t, err)
			require.EqualValues(t, -1, millis, "the lock key starts without an expiry")

			if tt.batch {
				_, held, applyErr := backend.Apply(ctx, ref, &store.Change{
					Token: owner, Batches: [][]string{{"a"}}, TTL: lockTTL,
				})
				require.NoError(t, applyErr)
				require.True(t, held)
			} else {
				require.NoError(t, backend.Renew(ctx, ref, owner, lockTTL))
			}

			reference.likeReference(ctx, t, raw, lockKey, "after the call")
		})
	}
}

// hasLife asserts that the key exists and expires: a reading above zero (-1 is a key without expiry, -2 no key).
func hasLife(ctx context.Context, tb testing.TB, raw Raw, key, what string) {
	tb.Helper()

	millis, err := raw.PTTL(ctx, key)
	require.NoError(tb, err)
	assert.Positive(tb, millis, what+": the key exists and expires")
}

// newReference takes the reference lock of the row for ttl.
func newReference(
	ctx context.Context, tb testing.TB, backend store.Store, layout store.Layout, base *store.Ref, ttl time.Duration,
) *reference {
	tb.Helper()

	ref := *base
	ref.Name = base.Name + "-reference"
	ref.Key = "lock:{" + ref.Name + "}"

	if layout == store.LayoutKeys {
		ref.Key += ":"
	}

	keys, err := segmentadmin.ImportKeys(ref.Key, "")
	require.NoError(tb, err)

	held, err := backend.Lock(ctx, &ref, ref.Name+"-owner", ttl)
	require.NoError(tb, err)
	require.True(tb, held)

	return &reference{key: keys.Lock}
}

// lives reads the lock under test and the reference in one transaction and returns lock minus reference.
func (r *reference) lives(ctx context.Context, tb testing.TB, raw Raw, lockKey, what string) time.Duration {
	tb.Helper()

	got, err := raw.PTTLs(ctx, lockKey, r.key)
	require.NoError(tb, err)
	require.Len(tb, got, readings)
	assert.Positive(tb, got[0], what+": the lock expires")
	assert.Positive(tb, got[1], what+": the reference expires")

	return time.Duration(got[0]-got[1]) * time.Millisecond
}

// likeReference asserts that the lock has the life of the reference to within [lifeTolerance].
func (r *reference) likeReference(ctx context.Context, tb testing.TB, raw Raw, lockKey, what string) {
	tb.Helper()

	diff := r.lives(ctx, tb, raw, lockKey, what)
	assert.InDelta(tb, 0, diff.Seconds(), lifeTolerance.Seconds(), what+": the life of a lock taken for the same ttl")
}

// all is the input of the call: the check runs once, when the call asks for the first id.
func (s *lifeSource) all() iter.Seq2[string, error] {
	return func(yield func(string, error) bool) {
		s.check()

		for _, id := range s.ids {
			if !yield(id, nil) {
				return
			}
		}
	}
}

func runLockInCall(t *testing.T, newStore func(t *testing.T) (store.Store, Raw)) {
	t.Helper()

	tests := []struct {
		name   string
		mode   segments.Mode
		layout store.Layout
		seed   []string
		set    []string // the members that Set makes; empty means Add or Remove of "a"
		remove bool
	}{
		{name: "add", mode: segments.ModeSnapshot, layout: store.LayoutSet},
		{name: "remove", mode: segments.ModeSnapshot, layout: store.LayoutSet, seed: []string{"a"}, remove: true},
		{name: "add, keys layout", mode: segments.ModeLookup, layout: store.LayoutKeys},
		{
			name:   "remove, keys layout",
			mode:   segments.ModeLookup,
			layout: store.LayoutKeys,
			seed:   []string{"a"},
			remove: true,
		},
		{
			name: "set in place", mode: segments.ModeSnapshot, layout: store.LayoutSet,
			seed: []string{"a", "b", "c", "d", "e", "f", "g", "h", "i", "j"},
			set:  []string{"a", "b", "c", "d", "e", "f", "g", "h", "i", "k"},
		},
		{
			name: "set by the swap", mode: segments.ModeSnapshot, layout: store.LayoutSet,
			seed: []string{"a", "b"}, set: []string{"c", "d"},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			backend, raw := newStore(t)
			writer, ref, lockKey := lockWriter(t, backend, lockTTL, tt.mode, tt.layout)
			ctx := t.Context()

			if len(tt.seed) > 0 {
				_, err := writer.Add(ctx, ref.Name, tt.seed)
				require.NoError(t, err)
			}

			ruler := newReference(ctx, t, backend, tt.layout, ref, lockTTL)
			checked := false
			check := func() {
				checked = true

				ruler.likeReference(ctx, t, raw, lockKey, tt.name)
			}

			var err error

			switch {
			case len(tt.set) > 0:
				_, err = writer.Set(
					ctx,
					ref.Name,
					tt.set,
					segmentpending.BeforeWrite(writer, func(context.Context) error {
						check()

						return nil
					}),
				)
			case tt.remove:
				_, err = writer.RemoveFrom(ctx, ref.Name, (&lifeSource{ids: []string{"a"}, check: check}).all())
			default:
				_, err = writer.AddFrom(ctx, ref.Name, (&lifeSource{ids: []string{"a"}, check: check}).all())
			}

			require.NoError(t, err)
			assert.True(t, checked, "the call read its input or reached its first write under the lock")
		})
	}
}

// runLockDefault pins the default life of the lock: a writer made without WithLockTTL holds a lock of at most a minute.
func runLockDefault(t *testing.T, newStore func(t *testing.T) (store.Store, Raw)) {
	t.Helper()

	backend, raw := newStore(t)
	writer, ref, lockKey := lockWriter(t, backend, 0, segments.ModeSnapshot, store.LayoutSet)
	ctx := t.Context()

	ruler := newReference(ctx, t, backend, store.LayoutSet, ref, time.Minute)
	checked := false
	src := &lifeSource{ids: []string{"a"}, check: func() {
		checked = true

		ruler.likeReference(ctx, t, raw, lockKey, "default life")
	}}

	_, err := writer.AddFrom(ctx, ref.Name, src.all())
	require.NoError(t, err)
	assert.True(t, checked)
	assert.Equal(t, time.Minute, segments.DefaultLockTTL)
}

func runLockRenewed(t *testing.T, newStore func(t *testing.T) (store.Store, Raw)) {
	t.Helper()

	backend, raw := newStore(t)
	_, ref, lockKey := lockWriter(t, backend, lockTTL, segments.ModeSnapshot, store.LayoutSet)
	ctx := t.Context()

	owner := ref.Name + "-owner"

	held, err := backend.Lock(ctx, ref, owner, shortTTL)
	require.NoError(t, err)
	require.True(t, held)
	hasLife(ctx, t, raw, lockKey, "taken")

	short := newReference(ctx, t, backend, store.LayoutSet, ref, shortTTL)

	_, held, err = backend.Apply(ctx, ref, &store.Change{Token: owner, Batches: [][]string{{"a"}}, TTL: lockTTL})
	require.NoError(t, err)
	require.True(t, held)

	// the renewed lock outlives a lock taken for the short ttl by about the difference of the two ttls, in one reading
	// of the server: halfway is far from both a lock that kept its short life and one that never ends
	ahead := short.lives(ctx, t, raw, lockKey, "renewed")
	assert.Greater(t, ahead, (lockTTL-shortTTL)/halfway, "the batch renewed the life to the configured ttl")

	require.NoError(t, backend.Unlock(ctx, ref, owner))
}

// runLockNeverShortened: a renewal (Renew, and the lease of a batch) with a ttl shorter than what is left leaves the
// longer life, and one with a longer ttl extends it. Each reading is a lock minus a reference taken for the long ttl.
func runLockNeverShortened(t *testing.T, newStore func(t *testing.T) (store.Store, Raw)) {
	t.Helper()

	backend, raw := newStore(t)
	_, ref, lockKey := lockWriter(t, backend, lockTTL, segments.ModeSnapshot, store.LayoutSet)
	ctx := t.Context()

	owner := ref.Name + "-owner"
	long := newReference(ctx, t, backend, store.LayoutSet, ref, lockTTL)

	held, err := backend.Lock(ctx, ref, owner, lockTTL)
	require.NoError(t, err)
	require.True(t, held)

	require.NoError(t, backend.Renew(ctx, ref, owner, shortTTL))
	assert.InDelta(t, 0, long.lives(ctx, t, raw, lockKey, "renewed short").Seconds(), lifeTolerance.Seconds(),
		"a renewal with a shorter ttl leaves the longer life")

	_, held, err = backend.Apply(ctx, ref, &store.Change{Token: owner, Batches: [][]string{{"a"}}, TTL: shortTTL})
	require.NoError(t, err)
	require.True(t, held)
	assert.InDelta(t, 0, long.lives(ctx, t, raw, lockKey, "batch short").Seconds(), lifeTolerance.Seconds(),
		"a batch with a shorter ttl leaves the longer life")

	require.NoError(t, backend.Unlock(ctx, ref, owner))

	held, err = backend.Lock(ctx, ref, owner, shortTTL)
	require.NoError(t, err)
	require.True(t, held)

	require.NoError(t, backend.Renew(ctx, ref, owner, lockTTL))
	assert.InDelta(t, 0, long.lives(ctx, t, raw, lockKey, "renewed long").Seconds(), lifeTolerance.Seconds(),
		"a renewal with a longer ttl extends the life")

	require.NoError(t, backend.Unlock(ctx, ref, owner))
}

// runLockDropped: a lock that its writer dropped blocks the next writer, and a lock ends by its ttl. The two halves
// take different locks, so that no assertion depends on the speed of the host: the blocking lock lives a minute (the
// refusal is asked while it is certainly there, with nothing to wait for), and the lock that must end is taken for a
// second and only polled for the success of a writer, with a bound of many ttls and no claim about how long it lives.
func runLockDropped(t *testing.T, newStore func(t *testing.T) (store.Store, Raw), realTime bool) {
	t.Helper()

	backend, raw := newStore(t)
	writer, ref, lockKey := lockWriter(t, backend, time.Minute, segments.ModeSnapshot, store.LayoutSet)
	ctx := t.Context()

	dropped := ref.Name + "-dropped"

	held, err := backend.Lock(ctx, ref, dropped, time.Minute) // taken, never released: the writer is gone
	require.NoError(t, err)
	require.True(t, held)
	hasLife(ctx, t, raw, lockKey, "dropped")

	_, err = writer.Add(ctx, ref.Name, []string{"a"})
	require.ErrorIs(t, err, segments.ErrWriterRunning, "refused at once, not waited for")

	if !realTime {
		return // the emulated server has no clock that moves: only a real one ends a lock by its ttl
	}

	require.NoError(t, backend.Unlock(ctx, ref, dropped))

	held, err = backend.Lock(ctx, ref, dropped, time.Second) // the lock that must end by itself
	require.NoError(t, err)
	require.True(t, held)

	// real time, on the clock of the server: the lock ends by itself within a bound of many ttls. A stall of the host
	// only ends it sooner, and the check of the deadline comes after the try
	//nolint:forbidigo // polls real external store TTL expiry
	deadline := time.Now().Add(expiryBound)

	for {
		_, err = writer.Add(ctx, ref.Name, []string{"a"})
		//nolint:forbidigo // polls real external store TTL expiry
		if err == nil || time.Now().After(deadline) {
			break
		}

		require.ErrorIs(t, err, segments.ErrWriterRunning)
		require.NoError(t, ctxwait.Sleep(ctx, poll))
	}

	require.NoError(t, err, "the dropped lock ended by its ttl")
}
