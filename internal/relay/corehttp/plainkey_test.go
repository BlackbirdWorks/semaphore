package corehttp_test

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/flagspec"
)

// oddKey is a plain string key with every character that a base64 or a UUID spelling uses besides letters and digits.
const (
	oddKey      = "a=b+c/d-e_f=="
	badPlainKey = "wrong-key"
)

// The plain string keys of an operator (not the hashed form) are accepted on the OFREP single route in every spelling
// of the header: X-API-Key, Bearer in either case, and a key with = + / - _. A bare Authorization value is not read by
// the authentication (the Bearer scheme only, as before). Every row has the answer of origin/main (checked on a copy).
func TestPlainKeys_OFREPSingle(t *testing.T) {
	t.Parallel()

	rig := newV2(t)
	rig.sets = append(
		rig.sets,
		flagspec.FlagSet{Name: "odd", Sources: []string{flagsObject}, APIKeys: []string{oddKey}},
	)
	rig.publish(t)
	rig.poll(t)

	handler, _ := rig.chain(t)

	tests := []struct {
		name       string
		headers    [][2]string
		wantStatus int
	}{
		{name: "plain key in X-API-Key", headers: [][2]string{{xAPIKey, tenantKey}}, wantStatus: http.StatusOK},
		{
			name:       "plain key as Bearer",
			headers:    [][2]string{{authzHeader, "Bearer " + tenantKey}},
			wantStatus: http.StatusOK,
		},
		{
			name:       "plain key as bearer in lower case",
			headers:    [][2]string{{authzHeader, "bearer " + tenantKey}},
			wantStatus: http.StatusOK,
		},
		{
			name:       "plain key as a bare Authorization value",
			headers:    [][2]string{{authzHeader, tenantKey}},
			wantStatus: http.StatusUnauthorized,
		},
		{name: "odd key in X-API-Key", headers: [][2]string{{xAPIKey, oddKey}}, wantStatus: http.StatusOK},
		{name: "odd key as Bearer", headers: [][2]string{{authzHeader, "Bearer " + oddKey}}, wantStatus: http.StatusOK},
		{
			name:       "odd key as a bare Authorization value",
			headers:    [][2]string{{authzHeader, oddKey}},
			wantStatus: http.StatusUnauthorized,
		},
		{
			name:       "empty Authorization and a valid X-API-Key",
			headers:    [][2]string{{authzHeader, ""}, {xAPIKey, tenantKey}},
			wantStatus: http.StatusOK,
		},
		{
			name:       "two Authorization headers, the first holds the key",
			headers:    [][2]string{{authzHeader, "Bearer " + tenantKey}, {authzHeader, "Bearer " + badPlainKey}},
			wantStatus: http.StatusOK,
		},
		{
			name:       "two Authorization headers, the second holds the key",
			headers:    [][2]string{{authzHeader, "Bearer " + badPlainKey}, {authzHeader, "Bearer " + tenantKey}},
			wantStatus: http.StatusUnauthorized,
		},
		{name: "wrong plain key", headers: [][2]string{{xAPIKey, badPlainKey}}, wantStatus: http.StatusUnauthorized},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			req := httptest.NewRequestWithContext(
				t.Context(),
				http.MethodPost,
				badKeySingle,
				strings.NewReader(badKeyBody),
			)
			req.Header.Set("Content-Type", "application/json")

			for _, header := range tt.headers {
				req.Header.Add(header[0], header[1])
			}

			rec := httptest.NewRecorder()
			handler.ServeHTTP(rec, req)

			assert.Equal(t, tt.wantStatus, rec.Code)
		})
	}
}
