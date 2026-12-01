package storekit_test

import (
	"net/http"
	"net/url"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storekit"
)

const (
	urlA    = "https://a.example/x"
	urlB    = "https://a.example/y"
	noInput = ""
)

func TestCheckHTTPHeaderName(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		input string
		want  bool
	}{
		{name: "a token", input: "X-Api-Key", want: true},
		{name: "an empty name", input: noInput},
		{name: "a space", input: "X Api"},
		{name: "a colon", input: "X:Api"},
		{name: "a name the store sets", input: "host"},
		{name: "a name the store sets, any case", input: "user-AGENT"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := storekit.CheckHTTPHeaderName(tt.input)

			assert.Equal(t, tt.want, err == nil, "%v", err)

			if !tt.want {
				require.ErrorIs(t, err, storekit.ErrHTTPHeader)
			}
		})
	}
}

func TestCheckHTTPHeaderValue(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		input string
		want  bool
	}{
		{name: "a value", input: "Bearer abc", want: true},
		{name: "a tab", input: "a\tb", want: true},
		{name: "an empty value", input: noInput},
		{name: "a line feed", input: "a\nb"},
		{name: "a delete character", input: "a\x7fb"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			err := storekit.CheckHTTPHeaderValue(tt.input)

			assert.Equal(t, tt.want, err == nil, "%v", err)
		})
	}
}

func TestHTTPRedirectPolicy(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name   string
		first  string
		target string
		limit  int
		want   bool
	}{
		{name: "the same origin", first: urlA, target: urlB, limit: 3, want: true},
		{
			name:   "the default port written out",
			first:  urlA,
			target: "https://a.example:443/y",
			limit:  3,
			want:   true,
		},
		{
			name:   "the upgrade of http on 80",
			first:  "http://a.example/x",
			target: urlB,
			limit:  3,
			want:   true,
		},
		{name: "another host", first: urlA, target: "https://b.example/y", limit: 3},
		{name: "another port", first: urlA, target: "https://a.example:8443/y", limit: 3},
		{name: "a lower scheme", first: urlA, target: "http://a.example/y", limit: 3},
		{
			name:   "an address with credentials",
			first:  urlA,
			target: "https://u:p@a.example/y",
			limit:  3,
		},
		{name: "no redirect allowed", first: urlA, target: urlB, limit: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			first, err := url.Parse(tt.first)
			require.NoError(t, err)

			target, err := url.Parse(tt.target)
			require.NoError(t, err)

			err = storekit.HTTPRedirectPolicy(tt.limit)(
				&http.Request{URL: target}, []*http.Request{{URL: first}},
			)

			assert.Equal(t, tt.want, err == nil, "%v", err)

			if !tt.want {
				require.ErrorIs(t, err, storekit.ErrHTTPRedirectRefused)
			}
		})
	}
}

func TestRetryAfter(t *testing.T) {
	t.Parallel()

	const bound = time.Minute

	tests := []struct {
		name  string
		input string
		want  time.Duration
	}{
		{name: "seconds", input: "12", want: 12 * time.Second},
		{name: "spaces around", input: " 5 ", want: 5 * time.Second},
		{name: "over the bound", input: "99999", want: bound},
		{name: "a number too large for 64 bits", input: "99999999999999999999999", want: bound},
		{name: "negative", input: "-4", want: 0},
		{name: "an empty retry-after", input: noInput, want: 0},
		{name: "text", input: "soon", want: 0},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, storekit.RetryAfter(tt.input, bound))
		})
	}
}
