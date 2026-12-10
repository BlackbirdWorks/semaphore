package polling_test

import (
	"fmt"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/ratelimit"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
)

// A failure whose text quotes a URL reaches the status of the source and the events (what /info shows) without the
// user info, the query and the fragment.
func TestSource_StatusHasNoURLSecrets(t *testing.T) {
	t.Parallel()

	tests := []struct {
		failErr  error
		name     string
		failList bool
		failGet  bool
	}{
		{name: "a listing that fails", failList: true, failErr: fmt.Errorf("%w: %s", errDown, urlWithSecrets())},
		{
			name: "a listing that is rate limited", failList: true,
			failErr: fmt.Errorf("%w: %s", ratelimit.ErrRateLimited, urlWithSecrets()),
		},
		{
			name: "a read that is rate limited", failGet: true,
			failErr: fmt.Errorf("%w: %s", ratelimit.ErrRateLimited, urlWithSecrets()),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			store := newMemStore(map[string]string{fileA: flagFile(1), setsPrefix + "a.yaml": setA})
			src := newSource(t, store, nil)

			store.mu.Lock()
			store.failList, store.failGet, store.failErr = tt.failList, tt.failGet, tt.failErr
			store.mu.Unlock()

			events, err := pass(t, src)
			require.Error(t, err)

			shown := fmt.Sprintf("%v|%+v|%v", err, events, src.Stats().LastError)
			for _, secret := range []string{"u:p", "sig=", "#f"} {
				assert.NotContains(t, shown, secret)
			}
		})
	}
}

func urlWithSecrets() string {
	return testsecret.Decode("aHR0cHM6Ly91OnBAaC5leGFtcGxlL3g/c2lnPVMjZg==")
}
