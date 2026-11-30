package semaphore_test

import (
	"bufio"
	"context"
	"encoding/json"
	"errors"
	"maps"
	"net/http"
	"net/http/httptest"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	controller "github.com/blackbirdworks/semaphore/cmd/relayproxy/handler/semaphore"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/helper"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/model"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service"
	"github.com/blackbirdworks/semaphore/cmd/relayproxy/service/stream"
	"github.com/blackbirdworks/semaphore/internal/protocol"
	"github.com/blackbirdworks/semaphore/modules/core/clock"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
	"github.com/blackbirdworks/semaphore/notifier"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
)

const (
	dataKey          = "data"
	getStreamV1Route = "GET /stream/v1/sse/flag/change"
)

var (
	errAPIKeyIsRequiredWhen = errors.New("apiKey is required when using flagsets")
	errUnknownAPIKey        = errors.New("unknown api key")
)

type mockFlagsetManagerSSE struct {
	service.NoResolverCapabilities

	err         error
	flagsetName string
	// wantKey, when set, is the only key that resolves: any other key is refused.
	wantKey   string
	isDefault bool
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

//nolint:ireturn // the seam of the HTTP layer: the core adapter and the engine clients of the tests are implementations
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

			sseService := stream.NewSSEService()
			defer sseService.Close()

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

			ctrl := controller.NewSSEFlagChange(sseService, flagsetMgr)
			e := http.NewServeMux()
			e.Handle(getStreamV1Route, helper.Handle(ctrl.Handler, false))

			srv := httptest.NewServer(e)
			defer srv.Close()

			req, err := http.NewRequestWithContext(ctx, http.MethodGet,
				srv.URL+"/stream/v1/sse/flag/change", http.NoBody)
			require.NoError(t, err)

			resp, err := (&http.Client{}).Do(req)
			require.NoError(t, err)

			defer resp.Body.Close()

			assert.Equal(t, http.StatusOK, resp.StatusCode)
			assert.Contains(t, resp.Header.Get(protocol.HeaderContentType), "text/event-stream")

			select {
			case <-subscribed:
			case <-ctx.Done():
				require.Fail(t, "timed out waiting for SSE client to subscribe")
			}

			before := clock.Now().Unix()

			require.NoError(t, sseService.BroadcastFlagChanges(fixtures.FlagsetDefault, tt.flagChange))

			event := readSSEEvent(t, resp)
			assert.NotEmpty(t, event["id"], "events should have an id")
			assert.Equal(t, "message", event["event"])

			var got model.OFREPSSEEvent
			require.NoError(t, json.Unmarshal([]byte(event[dataKey]), &got))
			assert.Equal(t, tt.wantEvent, got.Type)
			assert.GreaterOrEqual(t, got.LastModified, before)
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
		{name: "the key in the query", query: "?apiKey=key-a"},
		{name: "the key in X-API-Key: it is in no URL", header: http.Header{headerAPIKey: {"key-a"}}},
		{
			name:   "the key as a bearer token: it is in no URL",
			header: http.Header{headerAuthorization: {"Bearer key-a"}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
			defer cancel()

			sseService := stream.NewSSEService()
			defer sseService.Close()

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

			ctrl := controller.NewSSEFlagChange(sseService, flagsetMgr)
			e := http.NewServeMux()
			e.Handle(getStreamV1Route, helper.Handle(ctrl.Handler, false))

			srv := httptest.NewServer(e)
			defer srv.Close()

			req, err := http.NewRequestWithContext(ctx, http.MethodGet,
				srv.URL+"/stream/v1/sse/flag/change"+tt.query, http.NoBody)
			require.NoError(t, err)

			maps.Copy(req.Header, tt.header)

			resp, err := (&http.Client{}).Do(req)
			require.NoError(t, err)

			defer resp.Body.Close()

			assert.Equal(t, http.StatusOK, resp.StatusCode)

			select {
			case <-subscribed:
			case <-ctx.Done():
				require.Fail(t, "timed out waiting for SSE client to subscribe")
			}

			// Broadcast to flagsetB -- the client on flagsetA should NOT receive it.
			require.NoError(t, sseService.BroadcastFlagChanges("flagsetB", notifier.DiffCache{
				Added: map[string]flagdef.Flag{wrongFlag: &flagdef.InternalFlag{}},
			}))

			// Broadcast to flagsetA -- the client should receive this one.
			// The event id is a timestamp, so it tells us which broadcast was received.
			afterWrongBroadcast := clock.Now().UnixNano()

			require.NoError(t, sseService.BroadcastFlagChanges(fixtures.FlagsetCamel, notifier.DiffCache{
				Added: map[string]flagdef.Flag{rightFlag: &flagdef.InternalFlag{}},
			}))

			event := readSSEEvent(t, resp)
			id, err := strconv.ParseInt(event["id"], 10, 64)
			require.NoError(t, err)
			assert.GreaterOrEqual(t, id, afterWrongBroadcast,
				"client should only receive the event of its own flagset")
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
			apiKey: "unknown-key",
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

			sseService := stream.NewSSEService()
			defer sseService.Close()

			ctrl := controller.NewSSEFlagChange(sseService, tt.flagsetMgr)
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

			resp, err := (&http.Client{}).Do(req)
			require.NoError(t, err)

			defer resp.Body.Close()

			assert.Equal(t, tt.expectedStatus, resp.StatusCode)
		})
	}
}
