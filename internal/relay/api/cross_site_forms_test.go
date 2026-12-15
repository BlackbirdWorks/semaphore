package api_test

import (
	"net/http"
	"net/http/httptest"
	"testing"

	"github.com/stretchr/testify/assert"
)

// Fetch metadata comes from the browser itself: a page can not set a Sec-* header, so only the single lower case
// value that a browser sends matters. These rows state what the other forms do (a client that is not a browser can send
// anything and is not the threat): every form that reads cross-site is refused and an unknown value passes.
func TestOpsListener_CrossSiteHeaderForms(t *testing.T) {
	t.Parallel()

	refused := outcome{status: http.StatusForbidden, noSniff: nosniff, refusal: refusedSite}
	served := outcome{status: http.StatusOK, noSniff: nosniff}

	tests := map[string]struct {
		want   outcome
		values []string
	}{
		"the token a browser sends": {values: []string{"cross-site"}, want: refused},
		"upper case":                {values: []string{"Cross-Site"}, want: refused},
		"padded with spaces":        {values: []string{"  cross-site  "}, want: refused},
		"a list":                    {values: []string{"cross-site, same-origin"}, want: refused},
		"two lines, same-origin first": {
			values: []string{"same-origin", "cross-site"}, want: refused,
		},
		"two lines, cross-site first": {values: []string{"cross-site", "same-origin"}, want: refused},
		"unknown value":               {values: []string{"foo"}, want: served},
		"empty value":                 {values: []string{""}, want: served},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			req := httptest.NewRequestWithContext(t.Context(), http.MethodGet, pprofCmdline, http.NoBody)
			req.Header[secFetchSite] = tc.values

			rec := httptest.NewRecorder()
			corsServer(t, 1, nil).OpsHandler().ServeHTTP(rec, req)

			assert.Equal(t, tc.want, outcomeOf(reply{status: rec.Code, header: rec.Header(), body: rec.Body.String()}))
		})
	}
}

// A cross-site refusal comes before any other work: a request without an admin key gets the 403 of the refusal, not
// the 401 of the key check, and a top-level navigation (a link of another site, a popup) is refused like a fetch,
// because a navigation to the profiler costs CPU as much as a fetch does.
func TestOpsListener_CrossSiteRefusalComesFirstAndIncludesNavigations(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		headers map[string]string
		path    string
		method  string
		want    outcome
	}{
		"admin without a key, same-origin": {
			method: http.MethodPost, path: adminV1Retriever, headers: map[string]string{secFetchSite: "same-origin"},
			want: outcome{status: http.StatusUnauthorized, noSniff: nosniff},
		},
		"admin without a key, cross-site": {
			method: http.MethodPost, path: adminV1Retriever, headers: map[string]string{secFetchSite: crossSiteValue},
			want: outcome{status: http.StatusForbidden, noSniff: nosniff, refusal: refusedSite},
		},
		"link from another site to the profiler": {
			method: http.MethodGet, path: pprofSampling,
			headers: map[string]string{
				secFetchSite: crossSiteValue, "Sec-Fetch-Mode": "navigate", "Sec-Fetch-Dest": "document",
				"Sec-Fetch-User": "?1",
			},
			want: outcome{status: http.StatusForbidden, noSniff: nosniff, refusal: refusedSite},
		},
		"link from another site to the metrics": {
			method: http.MethodGet, path: metricsPath,
			headers: map[string]string{
				secFetchSite: crossSiteValue, "Sec-Fetch-Mode": "navigate", "Sec-Fetch-Dest": "document",
			},
			want: outcome{status: http.StatusForbidden, noSniff: nosniff, refusal: refusedSite},
		},
		"address typed in the browser": {
			method: http.MethodGet, path: metricsPath,
			headers: map[string]string{
				secFetchSite: "none", "Sec-Fetch-Mode": "navigate", "Sec-Fetch-Dest": "document", "Sec-Fetch-User": "?1",
			},
			want: outcome{status: http.StatusOK, noSniff: nosniff},
		},
	}

	for name, tc := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			got := outcomeOf(serve(t, corsServer(t, 1, nil).OpsHandler(), tc.method, tc.path, "", tc.headers))
			assert.Equal(t, tc.want, got)
		})
	}
}
