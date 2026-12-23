package ofrep_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/handler/ofrep"
	"github.com/blackbirdworks/semaphore/internal/relay/helper"
	"github.com/blackbirdworks/semaphore/internal/relay/metric"
	"github.com/blackbirdworks/semaphore/internal/relay/service"
	"github.com/blackbirdworks/semaphore/internal/relay/testhelpers/relaymock"
	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/protocol"
)

type behindVersion struct{}

type versionedFlagSet struct {
	service.FlagSet
}

func (behindVersion) ConfigETag() string        { return `"old-etag"` }
func (behindVersion) ConfigModified() time.Time { return time.Time{} }
func (behindVersion) ConfigSnapshot() uint64    { return 1 }
func (behindVersion) ConfigStamp() string       { return "" }

func (v versionedFlagSet) Capabilities() service.FlagSetCapabilities {
	caps := v.FlagSet.Capabilities()
	caps.Versioned = behindVersion{}

	return caps
}

func TestBulkEvaluateResolved_ReloadAuthErrors(t *testing.T) {
	t.Parallel()

	const adminKeyRefused = "the API key does not give access to a flag set"

	key := testsecret.Decode("ZXZhbC1rZXktZHVyaW5nLXJlbG9hZA==")

	tests := []struct {
		err      error
		name     string
		header   string
		value    string
		wantMsg  string
		wantCode int
	}{
		{
			name: "revoked x-api-key", header: helper.XAPIKeyHeader, value: key,
			err: service.ErrFlagSetNotFound, wantCode: http.StatusUnauthorized, wantMsg: helper.RefusedKeyMessage,
		},
		{
			name: "revoked bearer", header: protocol.HeaderAuthorization, value: "Bearer " + key,
			err: service.ErrFlagSetNotFound, wantCode: http.StatusUnauthorized, wantMsg: helper.RefusedBearerMessage,
		},
		{
			name: "x-api-key switched to admin key", header: helper.XAPIKeyHeader, value: key,
			err: service.ErrAdminKey, wantCode: http.StatusForbidden, wantMsg: adminKeyRefused,
		},
		{
			name: "bearer switched to admin key", header: protocol.HeaderAuthorization, value: "Bearer " + key,
			err: service.ErrAdminKey, wantCode: http.StatusForbidden, wantMsg: adminKeyRefused,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			engineCfg := relaymock.FileConfig(configFlagsLocation)
			base := relaymock.NewDefault(t, &engineCfg)
			resolved, err := base.FlagSet("")
			require.NoError(t, err)

			resolver := &relaymock.Resolver{
				Keyed: map[string]relaymock.KeyedAnswer{key: {Err: tt.err}},
			}
			ctrl := ofrep.NewOFREPEvaluate(resolver, &metric.Metrics{}, ofrep.EventStream{})

			req := httptest.NewRequestWithContext(
				t.Context(),
				http.MethodPost,
				bulkPath+"?flagConfigEtag=newer-etag",
				strings.NewReader(vipBody),
			)
			req.Header.Set(protocol.HeaderContentType, protocol.MIMEApplicationJSON)
			req.Header.Set(tt.header, tt.value)

			rec := httptest.NewRecorder()
			err = ctrl.BulkEvaluateResolved(rec, req, versionedFlagSet{FlagSet: resolved})
			require.Error(t, err)

			var httpErr *helper.HTTPError
			require.ErrorAs(t, err, &httpErr)
			assert.Equal(t, tt.wantCode, httpErr.Code)
			assert.Equal(t, tt.wantMsg, httpErr.Message)
		})
	}
}
