package semaphore_test

import (
	"bufio"
	"cmp"
	"context"
	"encoding/json/v2"
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/gorilla/websocket"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/handler/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/model"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/service/stream"
	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/pkgs/jsonkit"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
	"github.com/blackbirdworks/semaphore/testhelpers/testclient"
)

const (
	dataKey          = "data"
	getStreamV1Route = "GET /stream/v1/sse/flag/change"
)

const (
	resumeKeyQuery = "?apiKey=k"
	resumeSet      = "tenant"
	resumeETag     = "1a2b3c"
	resumeOldETag  = "4d5e6f"
	resumeSentinel = "5e47e1"
	otherSet       = "other-tenant"
	otherETag      = "7a8b9c"
	otherKey       = "other"
)

var (
	errAPIKeyIsRequiredWhen = errors.New("apiKey is required when using flagsets")
	errUnknownAPIKey        = errors.New("unknown api key")
)

var errStateLookup = errors.New("flag set lookup failed")

type mockFlagsetManagerSSE struct {
	service.NoResolverCapabilities

	err         error
	flagsetName string
	// wantKey, when set, is the only key that resolves: any other key is refused.
	wantKey   string
	isDefault bool
}

// versionedSet is a flag set that knows the configuration it serves.
type versionedSet struct {
	service.FlagSet

	etag  string
	stamp string
	// snapshot is the order of the configuration, zero when unknown
	snapshot uint64
}

func (m *mockFlagsetManagerSSE) FlagSetName(key string) (string, error) {
	if m.err != nil {
		return "", m.err
	}

	if m.wantKey != "" && key != m.wantKey {
		return "", errNoFlagSetAssociated
	}

	return m.flagsetName, nil
}

func (m *mockFlagsetManagerSSE) IsDefaultFlagSet() bool { return m.isDefault }

//nolint:ireturn // implements service.FlagSetResolver
func (*mockFlagsetManagerSSE) FlagSet(_ string) (service.FlagSet, error) {
	return nil, assert.AnError
}

func Test_SSE_FlagChange(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		flagChange notifier.DiffCache
		wantEvent  string
	}{
		{
			name: "update single flag",
			flagChange: notifier.DiffCache{
				Updated: map[string]notifier.DiffUpdated{
					fixtures.FlagKeyMy: {
						Before: &flagdef.InternalFlag{
							Variations: &map[string]*any{
								"A": new(any(true)),
								"B": new(any(false)),
							},
							DefaultRule: &flagdef.Rule{VariationResult: new("A")},
						},
						After: &flagdef.InternalFlag{
							Variations: &map[string]*any{
								"A": new(any(true)),
								"B": new(any(false)),
							},
							DefaultRule: &flagdef.Rule{VariationResult: new("B")},
						},
					},
				},
			},
			wantEvent: model.OFREPSSEEventTypeRefetchEvaluation,
		},
		{
			name: "add and delete flags at the same time",
			flagChange: notifier.DiffCache{
				Deleted: map[string]flagdef.Flag{
					"flag-1": &flagdef.InternalFlag{
						Variations: &map[string]*any{
							"A": new(any(true)),
						},
						DefaultRule: &flagdef.Rule{VariationResult: new("A")},
					},
				},
				Added: map[string]flagdef.Flag{
					"flag-2": &flagdef.InternalFlag{
						Variations: &map[string]*any{
							"B": new(any(false)),
						},
						DefaultRule: &flagdef.Rule{VariationResult: new("B")},
					},
				},
			},
			wantEvent: model.OFREPSSEEventTypeRefetchEvaluation,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			sseService := stream.NewSSEBroker()
			//nolint:errcheck // best-effort cleanup in defer
			defer func() { _ = sseService.Close(context.Background()) }()

			subscribed := make(chan struct{}, 1)

			sseService.SetOnSubscribe(func(_ string) {
				select {
				case subscribed <- struct{}{}:
				default:
				}
			})

			flagsetMgr := &mockFlagsetManagerSSE{
				flagsetName: fixtures.FlagsetDefault,
				isDefault:   true,
			}

			ctrl := semaphore.NewSSEFlagChange(sseService, flagsetMgr)
			e := http.NewServeMux()
			e.Handle(getStreamV1Route, helper.Handle(ctrl.Handler, false))

			srv := httptest.NewServer(e)
			defer srv.Close()

			req, err := http.NewRequestWithContext(ctx, http.MethodGet,
				srv.URL+"/stream/v1/sse/flag/change", http.NoBody)
			require.NoError(t, err)

			resp, err := testclient.New(t).Do(req)
			require.NoError(t, err)

			defer func() { assert.NoError(t, resp.Body.Close()) }()

			assert.Equal(t, http.StatusOK, resp.StatusCode)
			assert.Contains(t, resp.Header.Get(protocol.HeaderContentType), "text/event-stream")

			select {
			case <-subscribed:
			case <-ctx.Done():
				require.Fail(t, "timed out waiting for SSE client to subscribe")
			}

			// the clock of the package is one static instant: the date of the event is exactly that instant
			before := clock.Now().Unix()

			require.NoError(t, sseService.BroadcastFlagChanges(fixtures.FlagsetDefault, tt.flagChange))

			event := readSSEEvent(t, resp)
			assert.NotEmpty(t, event["id"], "events should have an id")
			assert.Equal(t, "message", event["event"])

			var got model.OFREPSSEEvent
			require.NoError(t, json.Unmarshal([]byte(event[dataKey]), &got, jsonkit.Lenient()))
			assert.Equal(t, tt.wantEvent, got.Type)
			assert.Equal(t, before, got.LastModified, "the event carries the date of the broadcast")
		})
	}
}

func Test_SSE_FlagChange_FlagsetScoping(t *testing.T) {
	t.Parallel()

	tests := []struct {
		header http.Header
		name   string
		query  string
	}{
		{name: "the key in the query", query: "?apiKey=" + testsecret.Decode("a2V5LWE=")},
		{
			name:   "the key in X-API-Key: it is in no URL",
			header: http.Header{headerAPIKey: {testsecret.Decode("a2V5LWE=")}},
		},
		{
			name:   "the key as a bearer token: it is in no URL",
			header: http.Header{headerAuthorization: {"Bearer " + testsecret.Decode("a2V5LWE=")}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			sseService := stream.NewSSEBroker()
			//nolint:errcheck // best-effort cleanup in defer
			defer func() { _ = sseService.Close(context.Background()) }()

			subscribed := make(chan struct{}, 1)

			sseService.SetOnSubscribe(func(_ string) {
				select {
				case subscribed <- struct{}{}:
				default:
				}
			})

			flagsetMgr := &mockFlagsetManagerSSE{
				flagsetName: fixtures.FlagsetCamel,
				isDefault:   false,
			}

			ctrl := semaphore.NewSSEFlagChange(sseService, flagsetMgr)
			e := http.NewServeMux()
			e.Handle(getStreamV1Route, helper.Handle(ctrl.Handler, false))

			srv := httptest.NewServer(e)
			defer srv.Close()

			req, err := http.NewRequestWithContext(ctx, http.MethodGet,
				srv.URL+"/stream/v1/sse/flag/change"+tt.query, http.NoBody)
			require.NoError(t, err)

			maps.Copy(req.Header, tt.header)

			resp, err := testclient.New(t).Do(req)
			require.NoError(t, err)

			defer func() { assert.NoError(t, resp.Body.Close()) }()

			assert.Equal(t, http.StatusOK, resp.StatusCode)

			select {
			case <-subscribed:
			case <-ctx.Done():
				require.Fail(t, "timed out waiting for SSE client to subscribe")
			}

			// Broadcast to flagsetB -- the client on flagsetA should NOT receive it. The two broadcasts differ by
			// content (the ETag, which is the event id), and the event of flagsetB carries the newer snapshot: a client
			// holds one pending event, and never takes an event that is older than the newest it was offered, so an
			// event of flagsetB that leaked to this client would also drop the broadcast of flagsetA that follows.
			require.NoError(t, sseService.BroadcastConfigChange("flagsetB", stream.ConfigIdentity{
				ModifiedAt: clock.Now(), ETag: "etag-of-flagsetB", Snapshot: 2,
			}))

			// Broadcast to flagsetA -- the client should receive this one.
			require.NoError(t, sseService.BroadcastConfigChange(fixtures.FlagsetCamel, stream.ConfigIdentity{
				ModifiedAt: clock.Now(), ETag: "etag-of-flagsetA", Snapshot: 1,
			}))

			event := readSSEEvent(t, resp)
			assert.Equal(t, "etag-of-flagsetA", event["id"], "client should only receive the event of its own flagset")
			assert.Contains(t, event[dataKey], model.OFREPSSEEventTypeRefetchEvaluation)
		})
	}
}

// readSSEEvent reads the next SSE event of the response and returns its fields.
func readSSEEvent(t *testing.T, resp *http.Response) map[string]string {
	t.Helper()

	fields := map[string]string{}

	scanner := bufio.NewScanner(resp.Body)
	for scanner.Scan() {
		line := scanner.Text()
		if strings.HasPrefix(line, ":") {
			continue // SSE comment (connection comment or heartbeat), ignored by clients
		}

		if line == "" && len(fields) > 0 {
			break
		}

		if key, value, ok := strings.Cut(line, ": "); ok {
			fields[key] = value
		}
	}

	require.NotEmpty(t, fields[dataKey], "should have received an SSE data line")

	return fields
}

func Test_SSE_FlagChange_Errors(t *testing.T) {
	t.Parallel()

	tests := []struct {
		flagsetMgr     *mockFlagsetManagerSSE
		name           string
		apiKey         string
		expectedStatus int
	}{
		{
			name:   "empty apiKey in flagset mode returns 400",
			apiKey: "",
			flagsetMgr: &mockFlagsetManagerSSE{
				isDefault: false,
				err:       errAPIKeyIsRequiredWhen,
			},
			expectedStatus: http.StatusBadRequest,
		},
		{
			name:   "FlagSetName error returns 400",
			apiKey: testsecret.Decode("dW5rbm93bi1rZXk="),
			flagsetMgr: &mockFlagsetManagerSSE{
				isDefault: false,
				err:       errUnknownAPIKey,
			},
			expectedStatus: http.StatusBadRequest,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			sseService := stream.NewSSEBroker()
			//nolint:errcheck // best-effort cleanup in defer
			defer func() { _ = sseService.Close(context.Background()) }()

			ctrl := semaphore.NewSSEFlagChange(sseService, tt.flagsetMgr)
			e := http.NewServeMux()
			e.Handle(getStreamV1Route, helper.Handle(ctrl.Handler, false))

			srv := httptest.NewServer(e)
			defer srv.Close()

			url := srv.URL + "/stream/v1/sse/flag/change"
			if tt.apiKey != "" {
				url += "?apiKey=" + tt.apiKey
			}

			ctx, cancel := context.WithTimeout(context.Background(), 5*time.Second)
			defer cancel()

			req, err := http.NewRequestWithContext(ctx, http.MethodGet, url, http.NoBody)
			require.NoError(t, err)

			resp, err := testclient.New(t).Do(req)
			require.NoError(t, err)

			defer func() { assert.NoError(t, resp.Body.Close()) }()

			assert.Equal(t, tt.expectedStatus, resp.StatusCode)
		})
	}
}

// resolver serves the tenant to the key "k" and to the public, and another tenant, with its own version, to "other".
// A lookup that fails for a key is given in errs.
func resolver(sets map[string]service.FlagSet, errs map[string]error) *relaymock.Resolver {
	names := map[string]string{"k": resumeSet, "": resumeSet, otherKey: otherSet}
	keyed := make(map[string]relaymock.KeyedAnswer, len(names))

	for key, name := range names {
		keyed[key] = relaymock.KeyedAnswer{Set: sets[key], Name: name, Err: errs[key]}
	}

	return &relaymock.Resolver{Keyed: keyed}
}

func versioned() map[string]service.FlagSet {
	return map[string]service.FlagSet{
		"k":      versionedSet{etag: resumeETag},
		"":       versionedSet{etag: resumeETag},
		otherKey: versionedSet{etag: otherETag},
	}
}

func (v versionedSet) ConfigSnapshot() uint64 { return v.snapshot }

func (v versionedSet) ConfigStamp() string { return v.stamp }

func (v versionedSet) ConfigETag() string { return v.etag }

func (versionedSet) ConfigModified() time.Time { return time.Unix(1_700_000_000, 0) }

func TestSSEFlagChange_Resume(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		manager *relaymock.Resolver
		stream  string
		query   string
		lastID  string
		// failed is the key whose lookup fails: the handler must have tried it
		failed  string
		wantIDs []string
		// wantStateErrors is the count of failed state lookups that the limiter reports.
		wantStateErrors uint64
	}{
		{
			name: "keyed, behind", manager: resolver(versioned(), nil),
			query: resumeKeyQuery, lastID: resumeOldETag, wantIDs: []string{resumeETag},
		},
		{
			name: "keyed, up to date", manager: resolver(versioned(), nil),
			query: resumeKeyQuery, lastID: resumeETag, wantIDs: nil,
		},
		{
			name: "public, behind", manager: resolver(versioned(), nil),
			query: "", lastID: resumeOldETag, wantIDs: []string{resumeETag},
		},
		{
			name: "public, up to date", manager: resolver(versioned(), nil),
			query: "", lastID: resumeETag, wantIDs: nil,
		},
		{
			name: "no header", manager: resolver(versioned(), nil),
			query: resumeKeyQuery, lastID: "", wantIDs: nil,
		},
		{
			name: "flag set without versions", manager: resolver(nil, nil),
			query: resumeKeyQuery, lastID: resumeOldETag, wantIDs: nil,
		},
		{
			name:    "the state of the key of the request",
			manager: resolver(versioned(), nil), stream: otherSet,
			query: "?apiKey=" + otherKey, lastID: resumeETag, wantIDs: []string{otherETag},
		},
		{
			// The stream still connects, serves the sentinel and sends no catch-up (a client of the same flag set
			// that can read the state is not affected); the failure is counted in the limiter, which the metrics read.
			name:    "the lookup of the state fails",
			manager: resolver(versioned(), map[string]error{"k": errStateLookup}),
			query:   resumeKeyQuery, lastID: resumeOldETag, wantIDs: nil, failed: "k", wantStateErrors: 1,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			name := cmp.Or(tt.stream, resumeSet)

			limiter := stream.NewLimiter()
			sseService := stream.NewSSEBroker(stream.WithLimiter(limiter))

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = sseService.Close(context.Background()) })

			mux := http.NewServeMux()
			mux.Handle(
				getStreamV1Route,
				helper.Handle(semaphore.NewSSEFlagChange(sseService, tt.manager).Handler, false),
			)

			srv := httptest.NewServer(mux)
			t.Cleanup(srv.Close)

			req, err := http.NewRequestWithContext(t.Context(), http.MethodGet,
				srv.URL+"/stream/v1/sse/flag/change"+tt.query, http.NoBody)
			require.NoError(t, err)

			if tt.lastID != "" {
				req.Header.Set("Last-Event-ID", tt.lastID)
			}

			resp, err := testclient.New(t).Do(req)
			require.NoError(t, err)

			//nolint:errcheck // best-effort cleanup in test teardown
			t.Cleanup(func() { _ = resp.Body.Close() })
			require.Equal(t, http.StatusOK, resp.StatusCode)

			scanner := bufio.NewScanner(resp.Body)
			require.True(t, scanner.Scan())
			require.Equal(t, ": connected", scanner.Text())

			// the sentinel ends the list: the catch-up, when there is one, was written before it
			require.NoError(t, sseService.BroadcastConfigChange(name, stream.ConfigIdentity{ETag: resumeSentinel}))

			var ids []string

			for scanner.Scan() {
				id, ok := strings.CutPrefix(scanner.Text(), "id: ")
				if !ok {
					continue
				}

				if id == resumeSentinel {
					break
				}

				ids = append(ids, id)
			}

			assert.Equal(t, tt.wantIDs, ids)

			assert.Equal(t, tt.wantStateErrors, limiter.Stats().ResumeStateErrors, "the failed state lookups")

			if tt.failed != "" {
				assert.Positive(t, tt.manager.FlagSetLookups(tt.failed), "the state of the key was read")
			}
		})
	}
}

// Capabilities states what the stub has: nothing of the flag set it wraps.
func (v versionedSet) Capabilities() service.FlagSetCapabilities {
	return service.FlagSetCapabilities{Versioned: v}
}

// The stream is given the order of the state the flag set serves when the client connects: the event of an older swap
// is never written to the client, over SSE and over a websocket.
func TestFlagChangeStreamsDropTheChangeOfAnOlderSwap(t *testing.T) {
	t.Parallel()

	sets := map[string]service.FlagSet{
		"k": versionedSet{etag: resumeETag, snapshot: 6}, "": versionedSet{etag: resumeETag, snapshot: 6},
	}

	t.Run("sse", func(t *testing.T) {
		t.Parallel()

		limiter := stream.NewLimiter()
		sseService := stream.NewSSEBroker(stream.WithLimiter(limiter))

		//nolint:errcheck // best-effort cleanup in test teardown
		t.Cleanup(func() { _ = sseService.Close(context.Background()) })

		mux := http.NewServeMux()
		mux.Handle(
			getStreamV1Route,
			helper.Handle(semaphore.NewSSEFlagChange(sseService, resolver(sets, nil)).Handler, false),
		)

		srv := httptest.NewServer(mux)
		t.Cleanup(srv.Close)

		req, err := http.NewRequestWithContext(t.Context(), http.MethodGet,
			srv.URL+"/stream/v1/sse/flag/change"+resumeKeyQuery, http.NoBody)
		require.NoError(t, err)

		resp, err := testclient.New(t).Do(req)
		require.NoError(t, err)

		//nolint:errcheck // best-effort cleanup in test teardown
		t.Cleanup(func() { _ = resp.Body.Close() })

		scanner := bufio.NewScanner(resp.Body)
		require.True(t, scanner.Scan())
		require.Equal(t, ": connected", scanner.Text())

		// the order is known before the first line: the swap 5 is older than the state the client connected at
		require.NoError(t, sseService.BroadcastConfigChange(resumeSet, stream.ConfigIdentity{ETag: "old", Snapshot: 5}))
		require.NoError(t, sseService.BroadcastConfigChange(resumeSet, stream.ConfigIdentity{ETag: "new", Snapshot: 7}))

		for scanner.Scan() {
			if id, ok := strings.CutPrefix(scanner.Text(), "id: "); ok {
				assert.Equal(t, "new", id)

				break
			}
		}

		assert.EqualValues(t, 1, limiter.Stats().Stale[stream.TransportSSE])
	})

	t.Run("websocket", func(t *testing.T) {
		t.Parallel()

		websocketService := stream.NewWebsocketBroker(stream.WithFlagDetails(true))

		//nolint:errcheck // best-effort cleanup in test teardown
		t.Cleanup(func() { _ = websocketService.Close(context.Background()) })

		mux := http.NewServeMux()
		mux.Handle(
			getWsV1Route,
			helper.Handle(semaphore.NewWsFlagChange(websocketService, resolver(sets, nil)).Handler, false),
		)

		srv := httptest.NewServer(mux)
		t.Cleanup(srv.Close)

		url := "ws" + strings.TrimPrefix(srv.URL, "http") + "/ws/v1/flag/change"
		conn, resp, err := websocket.DefaultDialer.DialContext(t.Context(), url, nil)
		require.NoError(t, err)
		require.NoError(t, resp.Body.Close())

		//nolint:errcheck // best-effort cleanup in test teardown
		t.Cleanup(func() { _ = conn.Close() })

		received, firstMsg := readFirstMessage(conn)

		// the broadcast of the swap 5 is counted as stale once the connection has its baseline: no luck passes it
		assert.Eventually(t, func() bool {
			websocketService.BroadcastChange(resumeSet, 5, swapDiff("old"))

			return websocketService.Stats().Stale > 0
		}, registerBound, time.Millisecond)

		websocketService.BroadcastChange(resumeSet, 7, swapDiff("new"))

		select {
		case <-firstMsg:
		case <-t.Context().Done():
			require.FailNow(t, "the change did not reach the client")
		}

		assert.Contains(t, string(<-received), "new")
	})
}

func swapDiff(name string) notifier.DiffCache {
	return notifier.DiffCache{Added: map[string]flagdef.Flag{name: &flagdef.InternalFlag{}}}
}
