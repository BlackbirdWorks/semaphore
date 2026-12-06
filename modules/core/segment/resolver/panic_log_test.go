package resolver_test

import (
	"context"
	"fmt"
	"log/slog"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/resolver"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/pkgs/panicguard"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

// TestAStoreThatKeepsPanickingIsLoggedOnceWithTheTypeOnly: the record of the panic of a store call is written when the
// store starts to panic, through the logger of the context of the call, and carries the type of the value, not the
// value.
func TestAStoreThatKeepsPanickingIsLoggedOnceWithTheTypeOnly(t *testing.T) {
	t.Parallel()

	logger, logs := slogutil.NewObserver(slog.LevelDebug)
	ctx := logctx.With(context.Background(), logger)
	res := newResolver(t, answersThenPanics{}, &resolver.Options{})

	for range 3 {
		err := res.Contains(ctx, []segment.Lookup{lk(segBeta, idAlice)})
		require.ErrorIs(t, err, resolver.ErrProviderPanic)
	}

	var records int

	for _, entry := range logs.All() {
		if entry.Message != panicguard.Message {
			continue
		}

		records++

		assert.Equal(t, slog.LevelError, entry.Level)
		assert.NotContains(t, fmt.Sprint(entry.Attrs), errBoom.Error())
	}

	assert.Equal(t, 1, records)
}
