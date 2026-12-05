package httpstore_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/httpstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

// The wait after a throttling answer is elapsed time: the system clock set back an hour while 31 seconds pass ends a
// wait of 30 seconds, and the next read is sent.
func TestStore_Get_ThrottleWaitIgnoresASteppedSystemClock(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, control *clocktest.Control) {
		t.Helper()

		store, fake, _ := startGitHub(t, "", ghBranchMain, func(c *httpstore.GitHubConfig) {
			c.Token = storekit.NewSecret(ghPlanted)
		})
		fake.Put(ghFileA, []byte("x"))

		fake.Secondary(30)

		_, err := read(t, store, "")
		require.ErrorIs(t, err, httpstore.ErrHTTPRateLimited)

		fake.Secondary(0)
		control.StepWall(-time.Hour)
		control.StepElapsed(31 * time.Second)

		obj, err := read(t, store, "")
		require.NoError(t, err, "the wait is over on the elapsed clock")
		assert.Equal(t, "x", string(obj.Bytes))
	})
}

// The pause between two exchanges of a GitHub App token is elapsed time: the system clock set back an hour while the
// pause passes allows the next exchange.
func TestGitHubApp_RetryPaceIgnoresASteppedSystemClock(t *testing.T) {
	t.Parallel()

	clocktest.Isolated(t, func(t *testing.T, control *clocktest.Control) {
		t.Helper()

		env := startApp(t, "", func(c *httpstore.GitHubConfig) { c.Now = nil })
		env.fail.Store(500)

		_, err := env.get(t.Context())
		require.ErrorIs(t, err, httpstore.ErrGitHubAppExchange)

		env.fail.Store(0)
		control.StepWall(-time.Hour)
		control.StepElapsed(11 * time.Second)

		_, err = env.get(t.Context())
		require.NoError(t, err, "the next exchange is made once the pause has passed")
		assert.Len(t, env.fake.Exchanges(), 2)
	})
}
