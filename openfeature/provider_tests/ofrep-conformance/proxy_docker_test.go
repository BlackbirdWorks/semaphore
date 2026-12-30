//go:build docker

package ofrepconformance_test

import (
	"context"
	"net"
	"net/http"
	"net/http/httputil"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	bulkPath = "/ofrep/v1/evaluate/flags"
	// neverPollMs is the poll interval of a web client that must send a request only when its context changes.
	neverPollMs = 3600000
)

// bulkExchange is what a web client sent for its bulk answer and what it got.
type bulkExchange struct {
	ifNoneMatch, etag string
	status            int
}

// relayProxy stands between some clients and the relay, and knows a client by its API key: it records their bulk
// requests, and makes the relay unreachable for one of them.
type relayProxy struct {
	bulk    map[string][]bulkExchange
	down    map[string]bool
	refused map[string]int
	// open cuts the requests that are being served, by key: a change stream stays open until the relay is gone.
	open map[string][]context.CancelFunc
	port int
	mu   sync.Mutex
}

func apiKeyOf(req *http.Request) string {
	if key := req.Header.Get("X-Api-Key"); key != "" {
		return key
	}

	if key := strings.TrimPrefix(req.Header.Get("Authorization"), "Bearer "); key != "" {
		return key
	}

	return req.URL.Query().Get("apiKey")
}

func startRelayProxy(t *testing.T, relayPort int) *relayProxy {
	t.Helper()

	listener, err := (&net.ListenConfig{}).Listen(t.Context(), "tcp", "127.0.0.1:0")
	require.NoError(t, err)

	addr, ok := listener.Addr().(*net.TCPAddr)
	require.True(t, ok)

	proxy := &relayProxy{
		port: addr.Port, bulk: map[string][]bulkExchange{}, down: map[string]bool{}, refused: map[string]int{},
		open: map[string][]context.CancelFunc{},
	}
	target := &url.URL{Scheme: "http", Host: "127.0.0.1:" + strconv.Itoa(relayPort)}
	forward := &httputil.ReverseProxy{
		Rewrite:        func(r *httputil.ProxyRequest) { r.SetURL(target) },
		ModifyResponse: proxy.record,
		FlushInterval:  -1,
	}
	server := &http.Server{
		ReadHeaderTimeout: callTimeout,
		Handler: http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
			if proxy.refuse(apiKeyOf(req)) {
				// the connection is closed without an answer, as with a relay that is gone
				panic(http.ErrAbortHandler)
			}

			ctx, cancel := context.WithCancel(req.Context())
			defer cancel()

			proxy.hold(apiKeyOf(req), cancel)
			forward.ServeHTTP(w, req.WithContext(ctx))
		}),
	}

	var served sync.WaitGroup

	served.Go(func() { assert.ErrorIs(t, server.Serve(listener), http.ErrServerClosed) })
	t.Cleanup(func() {
		assert.NoError(t, server.Close())
		served.Wait()
	})

	return proxy
}

func (p *relayProxy) refuse(key string) bool {
	p.mu.Lock()
	defer p.mu.Unlock()

	if p.down[key] {
		p.refused[key]++
	}

	return p.down[key]
}

func (p *relayProxy) record(resp *http.Response) error {
	if resp.Request.URL.Path != bulkPath {
		return nil
	}

	p.mu.Lock()
	defer p.mu.Unlock()

	key := apiKeyOf(resp.Request)
	p.bulk[key] = append(p.bulk[key], bulkExchange{
		ifNoneMatch: resp.Request.Header.Get("If-None-Match"), etag: resp.Header.Get("ETag"), status: resp.StatusCode,
	})

	return nil
}

func (p *relayProxy) setDown(key string, down bool) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.down[key] = down

	if down {
		for _, cancel := range p.open[key] {
			cancel()
		}

		delete(p.open, key)
	}
}

func (p *relayProxy) hold(key string, cancel context.CancelFunc) {
	p.mu.Lock()
	defer p.mu.Unlock()

	p.open[key] = append(p.open[key], cancel)
}

func (p *relayProxy) refusals(key string) int {
	p.mu.Lock()
	defer p.mu.Unlock()

	return p.refused[key]
}

func (p *relayProxy) exchanges(key string) []bulkExchange {
	p.mu.Lock()
	defer p.mu.Unlock()

	return slices.Clone(p.bulk[key])
}

// holdsConfiguration are the clients that answer from what they have loaded, also when the relay is gone.
func (c providerClient) holdsConfiguration() bool { return c.web() || c.kind == kindInProcess }

// outageFeature makes the relay unreachable for a client that is up, changes a flag, and lets the relay return.
func outageFeature(ctx context.Context, t *testing.T, r *driverRow) {
	t.Helper()

	config := r.config(r.key, defaultContext())
	config.RelayURL = r.proxyURL

	sdk := newSDKClient(r.driverURL, r.set)
	require.Nil(t, sdk.create(ctx, t, config))

	request := evaluationRequest{FlagKey: stringFlag, Type: typeString, Default: []byte(`"fallback"`)}
	if !r.client.web() {
		request.Context = defaultContext()
	}

	before := sdk.evaluate(ctx, t, &request)
	require.Equal(t, helloValue, before.Value, before.ErrorMessage)

	r.proxy.setDown(r.key, true)
	r.publishBye(t)

	want := "fallback"
	if r.client.holdsConfiguration() {
		want = helloValue

		// the client has met the outage once it has been refused
		require.Eventually(t, func() bool { return r.proxy.refusals(r.key) > 0 }, rowTimeout/2, changeCheck)
	}

	during := sdk.evaluate(ctx, t, &request)
	assert.Equal(t, want, during.Value, during.ErrorMessage)

	r.proxy.setDown(r.key, false)

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		after := sdk.evaluate(ctx, c, &request)
		assert.Equal(c, "bye", after.Value, after.ErrorMessage)
	}, rowTimeout/2, changeCheck)
}

// revalidationFeature follows the conditional requests of a polling web client: 304 while nothing changes, then 200
// with a new tag.
func revalidationFeature(ctx context.Context, t *testing.T, r *driverRow) {
	t.Helper()

	config := r.config(r.key, defaultContext())
	config.RelayURL = r.proxyURL

	sdk := newSDKClient(r.driverURL, r.set)
	require.Nil(t, sdk.create(ctx, t, config))

	require.Eventually(t, func() bool { return len(r.proxy.exchanges(r.key)) > 1 }, rowTimeout/2, changeCheck)

	seen := r.proxy.exchanges(r.key)
	first, second := seen[0], seen[1]
	require.NotEmpty(t, first.etag)
	assert.Equal(t, bulkExchange{status: http.StatusOK, etag: first.etag}, first)
	assert.Equal(t, bulkExchange{status: http.StatusNotModified, etag: first.etag, ifNoneMatch: first.etag}, second)

	r.publishBye(t)

	var changed bulkExchange

	require.Eventually(t, func() bool {
		all := r.proxy.exchanges(r.key)
		idx := slices.IndexFunc(all[1:], func(e bulkExchange) bool { return e.status == http.StatusOK })

		if idx >= 0 {
			changed = all[idx+1]
		}

		return idx >= 0
	}, rowTimeout/2, changeCheck)

	assert.Equal(t, first.etag, changed.ifNoneMatch)
	assert.NotEqual(t, first.etag, changed.etag)
}

// contextChangeFeature changes the static context of a web client: the same targeting key keeps the tag of the last
// answer and gets a new one in full, another targeting key starts without a tag.
func contextChangeFeature(ctx context.Context, t *testing.T, r *driverRow) {
	t.Helper()

	contextOf := func(user, plan string) map[string]any { return map[string]any{targetingKey: user, "plan": plan} }

	config := r.config(r.key, contextOf("u1", "free"))
	config.RelayURL, config.Options.PollIntervalMs = r.proxyURL, neverPollMs

	sdk := newSDKClient(r.driverURL, r.set)
	require.Nil(t, sdk.create(ctx, t, config))

	request := evaluationRequest{FlagKey: "plan_flag", Type: typeString, Default: []byte(`"fallback"`)}

	last := func() bulkExchange {
		all := r.proxy.exchanges(r.key)
		require.NotEmpty(t, all)

		return all[len(all)-1]
	}

	assert.Equal(t, "free-text", sdk.evaluate(ctx, t, &request).Value)

	tag := last().etag
	require.NotEmpty(t, tag)

	sdk.setContext(ctx, t, contextOf("u1", "pro"))

	sameUser := last()
	assert.Equal(t, bulkExchange{status: http.StatusOK, ifNoneMatch: tag, etag: sameUser.etag}, sameUser)
	assert.NotEqual(t, tag, sameUser.etag)
	assert.Equal(t, "pro-text", sdk.evaluate(ctx, t, &request).Value)

	sdk.setContext(ctx, t, contextOf("u2", "other"))

	otherUser := last()
	assert.Equal(t, bulkExchange{status: http.StatusOK, etag: otherUser.etag}, otherUser)
	assert.Equal(t, "free-text", sdk.evaluate(ctx, t, &request).Value)
}
