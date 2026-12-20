package helper_test

import (
	"errors"
	"log/slog"
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/blackbirdworks/huma-middleware/middleware/logging"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/requestlog"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/testhelpers/fixtures"
	"github.com/blackbirdworks/semaphore/testhelpers/slogutil"
)

const (
	tenant = "tenant"
)

var (
	errNoFlagSetAssociated = errors.New("no flag set associated to the API key")
	errNotFound            = errors.New("not found")
)

// namedManager is a flag set manager that routes the keys of names to a flag set name.
type namedManager struct {
	*relaymock.Resolver

	names map[string]string
}

func (m *namedManager) FlagSetName(apiKey string) (string, error) {
	if name, ok := m.names[apiKey]; ok {
		return name, nil
	}

	return "", errNoFlagSetAssociated
}

func TestRequestFlagSetOf(t *testing.T) {
	t.Parallel()

	routed := &semaphore.Client{}
	manager := &relaymock.Resolver{Set: relaymock.Engine{Client: routed}}
	unrouted := &relaymock.Resolver{Err: errNotFound}

	tests := []struct {
		manager     *relaymock.Resolver
		resolved    service.FlagSet
		wantFlagSet service.FlagSet
		name        string
		wantErr     bool
	}{
		{
			name:        "the flag set the authentication handed over is used, the routing changed since",
			manager:     unrouted,
			resolved:    relaymock.Engine{Client: routed},
			wantFlagSet: relaymock.Engine{Client: routed},
		},
		{
			name: "the flag set of the key is looked up when none was handed over", manager: manager,
			wantFlagSet: relaymock.Engine{Client: routed},
		},
		{name: "a key without flag set is an error when none was handed over", manager: unrouted, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
			req.Header.Set(helper.XAPIKeyHeader, fixtures.MetadataKey)

			flagset, err := helper.RequestFlagSetOf(req, tt.resolved, tt.manager)
			assert.Equal(t, tt.wantFlagSet, flagset)
			assert.Equal(t, tt.wantErr, err != nil)
		})
	}
}

func TestRequestFlagSetName(t *testing.T) {
	t.Parallel()

	manager := &namedManager{Resolver: &relaymock.Resolver{}, names: map[string]string{fixtures.MetadataKey: tenant}}

	tests := []struct {
		name         string
		apiKey       string
		wantName     string
		wantLogged   []any
		authenticate bool
		wantAuth     bool
		wantErr      bool
	}{
		{
			name: "the name resolved by the authentication is used", apiKey: fixtures.MetadataKey, authenticate: true,
			wantName: tenant, wantAuth: true, wantLogged: []any{tenant},
		},
		{
			name:       "the name of the key is looked up without authentication",
			apiKey:     fixtures.MetadataKey,
			wantName:   tenant,
			wantLogged: []any{tenant},
		},
		{name: "a key without flag set is an error", apiKey: "other", wantErr: true},
		{name: "a key without flag set is not authenticated", apiKey: "other", authenticate: true, wantErr: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			logger, logs := slogutil.NewObserver(slog.LevelDebug)

			var served *http.Request

			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, "/", nil)
			logging.Handler(http.HandlerFunc(func(_ http.ResponseWriter, r *http.Request) { served = r }),
				logging.WithLogger(logger)).
				ServeHTTP(httptest.NewRecorder(), req)

			ctx := served.Context()
			if tt.authenticate {
				authCtx, ok := helper.AuthenticateFlagSetName(ctx, manager, tt.apiKey)
				assert.Equal(t, tt.wantAuth, ok)

				ctx = authCtx
			}

			name, err := helper.RequestFlagSetName(ctx, manager, tt.apiKey)
			assert.Equal(t, tt.wantName, name)
			assert.Equal(t, tt.wantErr, err != nil)

			// the name is added to the logs of the request, once, however it was resolved.
			requestlog.From(ctx).InfoContext(ctx, "probe")
			require.Equal(t, 1, logs.Len())

			var logged []any

			for _, attr := range logs.All()[0].Attrs {
				if attr.Key == "flagset" {
					logged = append(logged, attr.Value.Any())
				}
			}

			assert.Equal(t, tt.wantLogged, logged)
		})
	}
}
