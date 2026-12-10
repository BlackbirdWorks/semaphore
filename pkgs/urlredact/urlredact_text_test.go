package urlredact_test

import (
	"fmt"
	"math/rand/v2"
	"net/url"
	"slices"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/pkgs/urlredact"
)

// message is an error that is only a text.
type message string

func (m message) Error() string { return string(m) }

const (
	quotedHost      = `'https://h'`
	fetchHostEnd    = `fetch https://h end`
	fetchProxyEnd   = `fetch https://proxy end`
	fetchNestedPath = `fetch https://proxy/hooks/ABC/https://o/DEF end`
)

// Several URLs in one text are all reduced, also when one ends at a closing quote and the next one follows at once.
func TestErrorText_SeveralURLs(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		text         string
		want         string
		wantHostOnly string
	}{
		{
			name: "two single-quoted URLs, the second right after the first",
			text: `a='https://h/p?q=SECRETA'b='https://h/q?z=SECRETB'`,
			want: `a='https://h/p'`, wantHostOnly: `a='https://h'`,
		},
		{
			name: "two single-quoted URLs with a comma",
			text: `url='https://h/a?x=SECRETA',next='https://h/b?y=SECRETB'`,
			want: `url='https://h/a'`, wantHostOnly: `url='https://h'`,
		},
		{
			name:         "three single-quoted URLs, with a comma, a semicolon and nothing",
			text:         `'https://h/1?s=SECRET1','https://h/2?s=SECRET2';'https://h/3?s=SECRET3''https://h/4?s=SECRET4'`,
			want:         `'https://h/1'`,
			wantHostOnly: quotedHost,
		},
		{
			name: "an apostrophe in the query of a single-quoted URL",
			text: `'https://h/p?x=a'b-SECRET'`,
			want: `'https://h/p'`, wantHostOnly: quotedHost,
		},
		{
			name: "an apostrophe in the user info of a single-quoted URL",
			text: `'https://u'x:SECRETPW@h/p'`,
			want: `'https://h/p'`, wantHostOnly: quotedHost,
		},
		{
			name: "a quoted URL and an unquoted one without a space",
			text: `'https://h/a?x=SECRETA'https://h/b?y=SECRETB`,
			want: `'https://h/a`, wantHostOnly: `'https://h`,
		},
		{
			name: "a URL in the query of another URL",
			text: `fetch https://h/p?next=https://o/SECRETMARKER failed`,
			want: `fetch https://h/p failed`, wantHostOnly: `fetch https://h failed`,
		},
		{
			name: "a URL with a secret host in the query of another URL",
			text: `fetch https://h/p?next=https://SECRETHOST.example/x failed`,
			want: `fetch https://h/p failed`, wantHostOnly: `fetch https://h failed`,
		},
		{
			name: "a URL in the fragment of another URL",
			text: `fetch https://h/p#next=https://o/SECRET2 end`,
			want: `fetch https://h/p end`, wantHostOnly: fetchHostEnd,
		},
		{
			name: "a URL in the query of a URL in the query of another URL",
			text: `fetch https://h/p?a=https://o/x?b=https://p/SECRET3 end`,
			want: `fetch https://h/p end`, wantHostOnly: fetchHostEnd,
		},
		{
			name: "a URL in the path of another URL loses its user info and its query",
			text: `fetch https://proxy/https://u:` + testsecret.Decode("U0VDUkVUNA==") + `@h/p?x=SECRET5 end`,
			want: `fetch https://proxy/https://h/p end`, wantHostOnly: fetchProxyEnd,
		},
		{
			name: "two URLs with a comma and no space, the first without a query",
			text: `fetch https://h/a,https://h2/b?y=SECRET6 end`,
			want: `fetch https://h/a,https://h2/b end`, wantHostOnly: fetchHostEnd,
		},
		{
			name: "two URLs with a comma and no space, the first with a query: the second is part of it",
			text: `fetch https://h/a?x=1,https://h2/b?y=SECRET7 end`,
			want: `fetch https://h/a end`, wantHostOnly: fetchHostEnd,
		},
		{
			name: "a URL in the path, host-only: the path is the secret, the nested URL goes with it",
			text: fetchNestedPath,
			want: fetchNestedPath, wantHostOnly: fetchProxyEnd,
		},
		{
			name: "the same in single quotes",
			text: `fetch 'https://proxy/hooks/ABC/https://o/DEF' end`,
			want: `fetch 'https://proxy/hooks/ABC/https://o/DEF' end`, wantHostOnly: `fetch 'https://proxy' end`,
		},
		{
			name: "a URL with user info in the path, host-only",
			text: `fetch https://proxy/hooks/ABC/https://u:` + testsecret.Decode(
				"U0VDUkVUOA==",
			) + `@o/DEF?k=SECRET9 end`,
			want: fetchNestedPath, wantHostOnly: fetchProxyEnd,
		},
		{
			name: "double-quoted URLs",
			text: `a="https://h/p?q=SECRETA"b="https://h/q?z=SECRETB"`,
			want: `a="https://h/p"b="https://h/q"`, wantHostOnly: `a="https://h"b="https://h"`,
		},
		{
			name: "double-quoted URLs with a comma",
			text: `"https://h/a?x=SECRETA","https://h/b?y=SECRETB"`,
			want: `"https://h/a","https://h/b"`, wantHostOnly: `"https://h","https://h"`,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, urlredact.ErrorText(message(tt.text)))
			assert.Equal(t, tt.wantHostOnly, urlredact.RedactSecretPathError(message(tt.text)).Error())
		})
	}
}

// Whatever delimiters, words and shapes surround the URLs of a text, no secret of a URL is left in the reduced text, in
// both modes (the seed is fixed: the same texts on every run).
func TestErrorText_NoSecretWhateverTheDelimiters(t *testing.T) {
	t.Parallel()

	delimiters := []string{
		"'", `"`, "(", ")", "[", "]", "<", ">", ",", ";", " ", "", "`", "|", "\t", "\n", "=", "{", "}", "&", "#", "'",
	}
	words := []string{"fetch", "failed", "a=", "url:", "of", "x", "next", "redirect/"}
	schemes := []string{
		"https", "http", "wss", "s3", "gs", "redis", "rediss", "valkey", "mongodb+srv", "postgres", "amqp", "HTTPS",
	}
	// the shapes of one URL, with the secret of the piece in a part that must go: the query, the user info, the
	// fragment, each with an apostrophe too, a URL as the value of a query and a URL in a path segment
	// (verbs: [1] the scheme, [2] the secret of the piece)
	shapes := []string{
		"%[1]s://h.example/p?q=" + testsecret.Decode(
			"JVsyXXM=",
		),
		"%[1]s://u:" + testsecret.Decode("JVsyXXM=") + "@h.example/p",
		"%[1]s://h.example/p#" + testsecret.Decode("JVsyXXM="),
		"%[1]s://h.example/p?q=a'%[2]s", "%[1]s://u'x:%[2]s@h.example/p", "%[1]s://h.example/p#a'%[2]s",
		"%[1]s://h.example/p?next=https://o.example/q?k=%[2]s", "%[1]s://h.example/p?next=https://o.example/%[2]s",
		"%[1]s://h.example/p?next=https://%[2]s.example/x", "%[1]s://h.example/p#next=https://o.example/%[2]s",
		"%[1]s://h.example/p?a=https://o.example/x?b=https://%[2]s.example/%[2]s",
		"%[1]s://h.example/p?next=wss://u:" + testsecret.Decode(
			"JVsyXXM=",
		) + "@" + testsecret.Decode(
			"JVsyXXM=",
		) + ".example/" + testsecret.Decode(
			"JVsyXXM=",
		),
		"%[1]s://h.example/redirect/https://o.example/x?k=%[2]s", "%[1]s://h.example/p?q=%[2]s'",
		"%[1]s://h.example:443/p?q='%[2]s",
	}
	// in host-only mode the path is dropped too: a URL in the path of another one (its user info, host, path, query) goes
	// with it, and only the host of the outermost URL may stay
	pathShapes := []string{
		"%[1]s://h.example/hooks/https://%[2]s.example/%[2]s", "%[1]s://h.example/hooks/%[2]s/https://o.example/%[2]s",
		"%[1]s://h.example/hooks/https://u:" + testsecret.Decode(
			"JVsyXXM=",
		) + "@" + testsecret.Decode(
			"JVsyXXM=",
		) + ".example/" + testsecret.Decode(
			"JVsyXXM=",
		) + "?k=" + testsecret.Decode(
			"JVsyXXM=",
		) + "#" + testsecret.Decode(
			"JVsyXXM=",
		),
		"%[1]s://h.example/%[2]s/wss://%[2]s.example:443/%[2]s'x",
	}
	rng := rand.New(rand.NewPCG(7, 11))

	build := func(shapeList []string) message {
		var text strings.Builder

		for piece := range 1 + rng.IntN(6) {
			_, _ = text.WriteString(delimiters[rng.IntN(len(delimiters))])
			_, _ = text.WriteString(words[rng.IntN(len(words))])
			_, _ = text.WriteString(delimiters[rng.IntN(len(delimiters))])

			secret := fmt.Sprintf("SECRET%d", piece)
			scheme := schemes[rng.IntN(len(schemes))]

			fmt.Fprintf(&text, shapeList[rng.IntN(len(shapeList))], scheme, secret)
			_, _ = text.WriteString(delimiters[rng.IntN(len(delimiters))])
		}

		return message(text.String())
	}

	for round := range 20000 {
		input := build(shapes)

		assert.NotContains(t, urlredact.ErrorText(input), "SECRET", "round %d: %s", round, input)
		assert.NotContains(t, urlredact.RedactSecretPathError(input).Error(), "SECRET", "round %d", round)

		hostInput := build(slices.Concat(shapes, pathShapes))

		hostOnly := urlredact.RedactSecretPathError(hostInput).Error()

		assert.NotContains(t, hostOnly, "SECRET", "host-only, round %d: %s", round, hostInput)
	}
}

// The cost is linear in the length of the text: a hostile text of a megabyte (nothing but scheme starts, or quoted
// URLs one after the other) is reduced in a fraction of a second. A quadratic reduction would not finish within the
// test timeout.
func TestErrorText_LinearCost(t *testing.T) {
	t.Parallel()

	const size = 1 << 20

	tests := []struct {
		name string
		unit string
	}{
		{name: "only scheme starts", unit: "https://"},
		{name: "only short scheme starts", unit: "a://"},
		{name: "quoted URLs one after the other", unit: "'https://h/p?x=1'"},
		{name: "URLs in the query of URLs", unit: "https://h/p?https://o/x"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			input := message(strings.Repeat(tt.unit, size/len(tt.unit)))

			assert.NotEmpty(t, urlredact.ErrorText(input))
			assert.NotEmpty(t, urlredact.RedactSecretPathError(input).Error())
		})
	}
}

// BenchmarkErrorText reports the cost of the reduction for the shapes that are the worst case of a naive scan.
func BenchmarkErrorText(b *testing.B) {
	for name, unit := range map[string]string{
		"scheme starts": "https://", "short scheme starts": "a://", "quoted URLs": "'https://h/p?x=1'",
		"URLs in queries": "https://h/p?https://o/x",
	} {
		input := message(strings.Repeat(unit, (1<<20)/len(unit)))

		b.Run(name, func(b *testing.B) {
			for range b.N {
				_ = urlredact.ErrorText(input)
			}
		})
	}
}

// A URL that sits in the query or the fragment of another one goes with it where a parsed URL is reduced: the query and
// the fragment are dropped as a whole (the URL of a span, the URL of a status).
func TestParsedURLs_NestedURLsGoWithTheQuery(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		raw          string
		want         string
		wantHostOnly string
	}{
		{
			name: "in the query", raw: "https://h/p?next=https://o/SECRETMARKER",
			want: "https://h/p", wantHostOnly: "https://h",
		},
		{
			name: "in the fragment", raw: "https://h/p#https://SECRETMARKER.example/x",
			want: "https://h/p", wantHostOnly: "https://h",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, urlredact.RedactURL(tt.raw))
			assert.Equal(t, tt.wantHostOnly, urlredact.RedactSecretPathURL(tt.raw))

			parsed, err := url.Parse(tt.raw)
			require.NoError(t, err)

			assert.Equal(t, tt.want, urlredact.WithoutSecrets(parsed).String(), "the URL of a span")
		})
	}
}
