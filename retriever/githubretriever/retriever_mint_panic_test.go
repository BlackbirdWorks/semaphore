package githubretriever_test

import (
	"context"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// panicOnceMint panics on the first access_tokens request and answers the others as the mock does.
type panicOnceMint struct {
	inner  appMockHTTP
	panics atomic.Int32
}

func (p *panicOnceMint) Do(req *http.Request) (*http.Response, error) {
	if strings.HasSuffix(req.URL.Path, "/access_tokens") && p.panics.Add(1) == 1 {
		panic("token endpoint exploded")
	}

	return p.inner.Do(req)
}

// A panic while the token is minted does not leave the reservation behind: the next call mints again.
func TestRetriever_Retrieve_MintPanic(t *testing.T) {
	t.Parallel()

	_, keyPEM := generateTestKey(t)
	client := &panicOnceMint{}
	r := newAppRetriever(keyPEM, &client.inner)
	r.SetHTTPClient(client)

	//nolint:errcheck // call is expected to panic in test
	require.Panics(t, func() { _, _ = r.Retrieve(t.Context()) })

	// the bound only ends the test if the reservation was left behind
	ctx, cancel := context.WithTimeout(t.Context(), time.Minute)
	defer cancel()

	got, err := r.Retrieve(ctx)
	require.NoError(t, err)
	assert.Equal(t, []byte(flagBody), got)
}
