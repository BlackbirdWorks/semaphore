package urlredact_test

import (
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/urlredact"
)

const (
	plainURL                = "https://h.example/a"
	get                     = "Get"
	parseREDACTEDInvalidURL = `parse "[REDACTED]": invalid URL`
	secretmarker            = "SECRETMARKER"
)

var (
	errBoom                  = errors.New("boom")
	errFailedToParseLocation = errors.New("failed to parse Location header")
	errBadHTTPSUSECRETMARKER = errors.New("bad https://u:SECRETMARKER-p@h/p?t=SECRETMARKER-q here")
	errRandomError           = errors.New("random error")
)

func TestRedactURLError(t *testing.T) {
	t.Parallel()

	const secretURL = "https://user:SECRETMARKER-pass@hooks.example.com/services/SECRETMARKER-token?key=SECRETMARKER-q"

	closed := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	closedURL := closed.URL
	closed.Close()

	_, parseErr := url.Parse(
		"https://{}hooks.example.com/SECRETMARKER-token", //nolint:staticcheck // SA1007: the invalid URL is the point
	)
	require.Error(t, parseErr)

	req, reqErr := http.NewRequestWithContext(t.Context(), http.MethodGet, closedURL+"/SECRETMARKER-token", http.NoBody)
	require.NoError(t, reqErr)

	resp, doErr := http.DefaultClient.Do(req)

	if resp != nil {
		require.NoError(t, resp.Body.Close())
	}

	require.Error(t, doErr)

	tests := []struct {
		name        string
		err         error
		wantMessage string
		wantSame    bool
	}{
		{name: "url.Parse error", err: parseErr, wantMessage: parseREDACTEDInvalidURL},
		{name: "http client error", err: doErr, wantMessage: `Get "[REDACTED]": dial tcp`},
		{
			name: "url.Error from a custom client", wantMessage: `Post "[REDACTED]": boom`,
			err: &url.Error{Op: "Post", URL: secretURL, Err: errBoom},
		},
		{
			name: "wrapped url.Error", wantMessage: `Get "[REDACTED]": EOF`,
			err: fmt.Errorf("wrapped: %w", &url.Error{Op: get, URL: secretURL, Err: io.EOF}),
		},
		{
			name:        "malformed redirect location",
			wantMessage: `Get "[REDACTED]": invalid Location header`,
			err: &url.Error{
				Op:  get,
				URL: secretURL,
				Err: fmt.Errorf(
					"%w %q: invalid character",
					errFailedToParseLocation,
					"https://u:SECRETMARKER-p@bad host/x",
				),
			},
		},
		{
			name:        "cause quoting an url",
			wantMessage: `Get "[REDACTED]": bad [REDACTED] here`,
			err: &url.Error{
				Op:  get,
				URL: secretURL,
				Err: errBadHTTPSUSECRETMARKER,
			},
		},
		{
			name:        "plain error is untouched",
			err:         errRandomError,
			wantMessage: "random error",
			wantSame:    true,
		},
		{name: "nil", err: nil, wantSame: true},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := urlredact.RedactURLError(tt.err)
			if tt.err == nil {
				assert.NoError(t, got)

				return
			}

			assert.NotContains(t, got.Error(), secretmarker)
			assert.Contains(t, got.Error(), tt.wantMessage)

			if tt.wantSame {
				assert.Equal(t, tt.err, got)
			}

			if urlErr, ok := errors.AsType[*url.Error](tt.err); ok {
				assert.ErrorAs(t, got, &urlErr, "the error stays a *url.Error")
			}
		})
	}
}

func TestRedactURL(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		raw  string
		want string
	}{
		{
			name: "userinfo and query dropped",
			raw:  "https://user:SECRETMARKER@flags.example.com/SECRETMARKER/b.yaml?token=SECRETMARKER#frag",
			want: "https://flags.example.com",
		},
		{name: "scheme and host kept", raw: "http://localhost:8080/flags", want: "http://localhost:8080"},
		{name: "unparsable value replaced", raw: "http://us:SECRETMARKER@host:bad/x", want: urlredact.RedactedURL},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := urlredact.RedactURL(tt.raw)
			assert.Equal(t, tt.want, got)
			assert.NotContains(t, got, secretmarker)
		})
	}
}

func TestRedactURLError_UnparsableURLs(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		raw  string
		// wantMessage is the redacted error of url.Parse(raw)
		wantMessage string
	}{
		{
			name:        "password parsed as invalid port",
			raw:         "https://user:SECRETMARKER",
			wantMessage: parseREDACTEDInvalidURL,
		},
		{
			name:        "invalid port with path",
			raw:         "https://h:99999SECRETMARKER/p",
			wantMessage: parseREDACTEDInvalidURL,
		},
		{
			name:        "invalid escape in path",
			raw:         "https://u:p@h/%zzSECRETMARKER",
			wantMessage: parseREDACTEDInvalidURL,
		},
		{
			name:        "invalid escape in user info",
			raw:         "https://u%zzSECRETMARKER:p@h",
			wantMessage: parseREDACTEDInvalidURL,
		},
		{name: "control character", raw: "https://h/\x7fSECRETMARKER", wantMessage: parseREDACTEDInvalidURL},
		{name: "missing scheme", raw: "://SECRETMARKER", wantMessage: parseREDACTEDInvalidURL},
		{
			name:        "colon in first path segment",
			raw:         "1http://SECRETMARKER",
			wantMessage: parseREDACTEDInvalidURL,
		},
		{name: "unclosed ipv6 host", raw: "https://[::1SECRETMARKER/", wantMessage: parseREDACTEDInvalidURL},
		{
			name:        "invalid host character",
			raw:         "https://h{}SECRETMARKER",
			wantMessage: parseREDACTEDInvalidURL,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, parseErr := url.Parse(tt.raw)
			require.Error(t, parseErr)
			require.Contains(t, parseErr.Error(), secretmarker, "the shape must make url.Parse quote the input")

			_, reqErr := http.NewRequestWithContext(t.Context(), http.MethodGet, tt.raw, http.NoBody)
			require.Error(t, reqErr)

			assert.Equal(t, tt.wantMessage, urlredact.RedactURLError(parseErr).Error())

			for _, in := range []error{parseErr, reqErr, fmt.Errorf("wrapped: %w", parseErr)} {
				got := urlredact.RedactURLError(in)
				require.Error(t, got)
				assert.NotContains(t, got.Error(), secretmarker)
				assert.NotContains(t, fmt.Sprintf("%v %+v %#v", got, got, got), secretmarker)
				assert.Contains(t, got.Error(), urlredact.RedactedURL)
			}
		})
	}
}

func TestWithoutSecrets(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		in   string
		want string
	}{
		{name: "the query is dropped", in: "https://h.example/a/b?sig=SECRET", want: "https://h.example/a/b"},
		{name: "the user info is dropped", in: "https://u:SECRET@h.example/a", want: plainURL},
		{name: "the fragment is dropped", in: "https://h.example/a#SECRET", want: plainURL},
		{name: "an empty query mark is dropped", in: "https://h.example/a?", want: plainURL},
		{name: "the path is kept", in: "https://h.example/a%2Fb", want: "https://h.example/a%2Fb"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			parsed, err := url.Parse(tt.in)
			require.NoError(t, err)

			assert.Equal(t, tt.want, urlredact.WithoutSecrets(parsed).String())
			assert.Equal(t, tt.in, parsed.String(), "the argument is not changed")
		})
	}

	assert.Nil(t, urlredact.WithoutSecrets(nil))
}
