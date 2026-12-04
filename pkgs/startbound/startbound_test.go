package startbound_test

import (
	"context"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/startbound"
)

const bound = time.Minute

func TestNew(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		timeout time.Duration
		wantNil bool
	}{
		{name: "one minute", timeout: bound},
		{name: "zero is no bound", timeout: 0, wantNil: true},
		{name: "negative is no bound", timeout: -time.Second, wantNil: true},
	}

	for _, tcase := range tests {
		t.Run(tcase.name, func(t *testing.T) {
			t.Parallel()

			win := startbound.New(t.Context(), tcase.timeout)
			assert.Equal(t, tcase.wantNil, win == nil)

			if win != nil {
				win.Release()
			}
		})
	}
}

// A call bound by the window gets the one deadline of the start, the same for every call, and is cancelled at it.
func TestWindow_Bound(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		begin := time.Now()
		win := startbound.New(context.Background(), bound)

		defer win.Release()

		time.Sleep(10 * time.Second)

		first, endFirst := win.Bound(context.Background())
		defer endFirst()

		second, endSecond := win.Bound(context.Background())
		defer endSecond()

		for _, ctx := range []context.Context{first, second} {
			deadline, ok := ctx.Deadline()
			require.True(t, ok)
			assert.Equal(t, begin.Add(bound), deadline, "one deadline from the start, not one for each call")
		}

		time.Sleep(bound - 10*time.Second - time.Nanosecond)
		synctest.Wait()
		require.NoError(t, first.Err(), "not cancelled before the deadline")
		assert.False(t, win.Expired())

		time.Sleep(time.Nanosecond)
		synctest.Wait()
		require.ErrorIs(t, first.Err(), context.DeadlineExceeded, "cancelled at the deadline")
		assert.True(t, win.Expired())

		// after the deadline a call keeps its own context
		late, endLate := win.Bound(context.Background())
		defer endLate()

		_, ok := late.Deadline()
		assert.False(t, ok)
	})
}

// The end of the start (the first pull is complete) frees later calls of the deadline; Within goes on until the time
// has passed.
func TestWindow_End(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		win := startbound.New(context.Background(), bound)

		defer win.Release()

		win.End()

		after, end := win.Bound(context.Background())
		defer end()

		_, ok := after.Deadline()
		assert.False(t, ok, "Bound ends with the start")

		within, endWithin := win.Within(context.Background())
		defer endWithin()

		_, ok = within.Deadline()
		assert.True(t, ok, "Within runs until the time has passed")
	})
}

// A released window is no expiry and binds nothing; a nil window does nothing.
func TestWindow_ReleasedAndNil(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		released := startbound.New(context.Background(), bound)
		released.Release()
		time.Sleep(2 * bound)

		assert.False(t, released.Expired())

		ctx, end := released.Within(context.Background())
		defer end()

		_, ok := ctx.Deadline()
		assert.False(t, ok)

		var none *startbound.Window

		none.End()
		none.Release()
		assert.False(t, none.Expired())
		assert.Nil(t, none.Done())

		ctx, end = none.Bound(context.Background())
		defer end()

		_, ok = ctx.Deadline()
		assert.False(t, ok)
	})
}

// Done is closed at the deadline.
func TestWindow_Done(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		win := startbound.New(context.Background(), bound)

		defer win.Release()

		select {
		case <-win.Done():
			require.Fail(t, "closed before the deadline")
		default:
		}

		time.Sleep(bound)
		synctest.Wait()

		select {
		case <-win.Done():
		default:
			require.Fail(t, "not closed at the deadline")
		}
	})
}
