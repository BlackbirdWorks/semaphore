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

	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/urlredact"
)

const (
	plainURL                = "https://h.example/a"
	get                     = "Get"
	post                    = "Post"
	parseREDACTEDInvalidURL = `parse "[REDACTED]": invalid URL`
)

var (
	errBoom                  = errors.New("boom")
	errFailedToParseLocation = errors.New("failed to parse Location header")
	errBadHTTPSUSECRETMARKER = errors.New(
		"bad https://u:" + testsecret.Decode("U0VDUkVUTUFSS0VSLXA=") + "@h/p?t=SECRETMARKER-q here",
	)
	errRandomError = errors.New("random error")
	errApostrophe  = errors.New("fetch https://h.example/p?sig='SECRETMARKER-x failed")
	errQuoted      = errors.New(
		"fetch 'https://u:" + testsecret.Decode("U0VDUkVUTUFSS0VS") + "@h.example/p?q=1' failed",
	)
	errBadURL = errors.New("bad")
)

func TestRedactURLError(t *testing.T) {
	t.Parallel()

	secretURL := "https://user:" + testsecret.Decode(
		"U0VDUkVUTUFSS0VSLXBhc3M=",
	) + "@hooks.example.com/services/token?key=SECRETMARKER-q#SECRETMARKER-f"

	closed := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) {}))
	closedURL := closed.URL
	closed.Close()

	req, reqErr := http.NewRequestWithContext(
		t.Context(), http.MethodGet, closedURL+"/path?sig="+testsecret.Decode("U0VDUkVUTUFSS0VS"), http.NoBody)
	require.NoError(t, reqErr)

	// The request goes to a local server on loopback, so the timeouts of pkgs/httpclient add nothing.
	resp, doErr := http.DefaultClient.Do(req) //nolint:forbidigo // reason in the comment above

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
		{name: "http client error", err: doErr, wantMessage: `Get "` + closedURL + `/path": dial tcp`},
		{
			name:        "url.Error from a custom client",
			wantMessage: `Post "https://hooks.example.com/services/token": boom`,
			err:         &url.Error{Op: post, URL: secretURL, Err: errBoom},
		},
		{
			name: "wrapped url.Error", wantMessage: `wrapped: Get "https://hooks.example.com/services/token": EOF`,
			err: fmt.Errorf("wrapped: %w", &url.Error{Op: get, URL: secretURL, Err: io.EOF}),
		},
		{
			name:        "malformed redirect location",
			wantMessage: `Get "https://hooks.example.com/services/token": invalid Location header`,
			err: &url.Error{
				Op:  get,
				URL: secretURL,
				Err: fmt.Errorf(
					"%w %q: invalid character",
					errFailedToParseLocation,
					"https://u:"+testsecret.Decode("U0VDUkVUTUFSS0VSLXA=")+"@bad host/x",
				),
			},
		},
		{
			name:        "cause quoting an url",
			wantMessage: `Get "https://hooks.example.com/services/token": bad https://h/p here`,
			err:         &url.Error{Op: get, URL: secretURL, Err: errBadHTTPSUSECRETMARKER},
		},
		{
			name:        "a plain text error with a URL in a wrapped chain",
			wantMessage: "calling: store failed for https://h.example/p: boom",
			err: fmt.Errorf("calling: %w", fmt.Errorf(
				"store failed for %s: %w",
				"https://user:SECRETMARKER-pw"+
					"@h.example/p?sig="+testsecret.Decode("U0VDUkVUTUFSS0VSLWFiYw==")+"#SECRETMARKER-f",
				errBoom,
			)),
		},
		{
			name:        "a URL at the end of a sentence keeps its punctuation",
			wantMessage: "bad url https://h.example/p.",
			err: fmt.Errorf(
				"%w url %s",
				errBadURL,
				"https://h.example/p?sig="+testsecret.Decode("U0VDUkVUTUFSS0VS")+".",
			),
		},
		{
			name:        "an apostrophe inside the URL does not end it",
			wantMessage: "fetch https://h.example/p failed",
			err:         errApostrophe,
		},
		{
			name:        "a URL in single quotes ends at the closing quote",
			wantMessage: "fetch 'https://h.example/p' failed",
			err:         errQuoted,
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

			assert.NotContains(t, fmt.Sprintf("%v|%+v|%#v|%s", got, got, got, got), secretmarker())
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

func TestRedactSecretPathError(t *testing.T) {
	t.Parallel()

	const hook = "https://hooks.example.com/services/SECRETMARKER-token?key=q"

	tests := []struct {
		err         error
		wantIs      error
		name        string
		wantMessage string
	}{
		{
			name: "url.Error", err: &url.Error{Op: post, URL: hook, Err: errBoom},
			wantMessage: `Post "https://hooks.example.com": boom`, wantIs: errBoom,
		},
		{
			name: "plain text with the path secret", err: fmt.Errorf("send: %w: %s", errBoom, hook),
			wantMessage: "send: boom: https://hooks.example.com", wantIs: errBoom,
		},
		{
			name: "a wrapped url.Error", err: fmt.Errorf("send: %w", &url.Error{Op: post, URL: hook, Err: io.EOF}),
			wantMessage: `send: Post "https://hooks.example.com": EOF`, wantIs: io.EOF,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := urlredact.RedactSecretPathError(tt.err)
			assert.Equal(t, tt.wantMessage, got.Error())
			assert.NotContains(t, fmt.Sprintf("%v|%+v|%#v", got, got, got), secretmarker())
			assert.ErrorIs(t, got, tt.wantIs)
		})
	}

	assert.NoError(t, urlredact.RedactSecretPathError(nil))
}

func TestRedactURL(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		raw          string
		want         string
		wantHostOnly string
	}{
		{
			name: "userinfo, query and fragment dropped, the path kept",
			raw: "https://user:" + testsecret.Decode(
				"U0VDUkVUTUFSS0VS",
			) + "@flags.example.com/dir/b.yaml?token=" + testsecret.Decode(
				"U0VDUkVUTUFSS0VS",
			) + "#frag",
			want:         "https://flags.example.com/dir/b.yaml",
			wantHostOnly: "https://flags.example.com",
		},
		{
			name: "scheme host and path kept", raw: "http://localhost:8080/flags",
			want: "http://localhost:8080/flags", wantHostOnly: "http://localhost:8080",
		},
		{
			name:         "unparsable value replaced",
			raw:          "http://us:" + testsecret.Decode("U0VDUkVUTUFSS0VS") + "@host:bad/x",
			want:         urlredact.RedactedURL,
			wantHostOnly: urlredact.RedactedURL,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, urlredact.RedactURL(tt.raw))
			assert.Equal(t, tt.wantHostOnly, urlredact.RedactSecretPathURL(tt.raw))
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
			raw:         "https://u:" + testsecret.Decode("cA==") + "@h/%zzSECRETMARKER",
			wantMessage: parseREDACTEDInvalidURL,
		},
		{
			name:        "invalid escape in user info",
			raw:         "https://u%zzSECRETMARKER:" + testsecret.Decode("cA==") + "@h",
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
			require.Contains(t, parseErr.Error(), secretmarker(), "the shape must make url.Parse quote the input")

			_, reqErr := http.NewRequestWithContext(t.Context(), http.MethodGet, tt.raw, http.NoBody)
			require.Error(t, reqErr)

			assert.Equal(t, tt.wantMessage, urlredact.RedactURLError(parseErr).Error())

			for _, in := range []error{parseErr, reqErr, fmt.Errorf("wrapped: %w", parseErr)} {
				got := urlredact.RedactURLError(in)
				require.Error(t, got)
				assert.NotContains(t, got.Error(), secretmarker())
				assert.NotContains(t, fmt.Sprintf("%v %+v %#v", got, got, got), secretmarker())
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
		{
			name: "the query is dropped",
			in:   "https://h.example/a/b?sig=" + testsecret.Decode("U0VDUkVU"),
			want: "https://h.example/a/b",
		},
		{
			name: "the user info is dropped",
			in:   "https://u:" + testsecret.Decode("U0VDUkVU") + "@h.example/a",
			want: plainURL,
		},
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

func TestRedactURLError_KeepsTheChain(t *testing.T) {
	t.Parallel()

	marker := testsecret.Decode("U0VDUkVUTUFSS0VS")
	chain := fmt.Errorf("calling %s: %w", "https://u:"+marker+"@h.example/p?q="+marker, errBoom)
	got := urlredact.RedactURLError(chain)

	require.ErrorIs(t, got, errBoom)
	assert.Equal(t, "calling https://h.example/p: boom", got.Error())
}

func TestErrorText(t *testing.T) {
	t.Parallel()

	tests := []struct {
		err  error
		name string
		want string
	}{
		{name: "nil", err: nil, want: ""},
		{name: "no URL", err: errBoom, want: "boom"},
		{
			name: "a URL in the text", want: "the store failed: https://h.example/x: boom",
			err: fmt.Errorf(
				"the store failed: %s: %w",
				"https://u:"+testsecret.Decode("cA==")+"@h.example/x?sig="+testsecret.Decode("U0VDUkVUTUFSS0VS")+"#f",
				errBoom,
			),
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, urlredact.ErrorText(tt.err))
		})
	}
}

func secretmarker() string {
	return testsecret.Decode("U0VDUkVUTUFSS0VS")
}
