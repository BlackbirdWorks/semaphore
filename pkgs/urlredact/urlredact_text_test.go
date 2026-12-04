package urlredact_test

import (
	"fmt"
	"math/rand/v2"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/pkgs/urlredact"
)

// message is an error that is only a text.
type message string

func (m message) Error() string { return string(m) }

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
			want: `a='https://h/p'https://h/q'`, wantHostOnly: `a='https://h'https://h'`,
		},
		{
			name: "two single-quoted URLs with a comma",
			text: `url='https://h/a?x=SECRETA',next='https://h/b?y=SECRETB'`,
			want: `url='https://h/a'https://h/b'`, wantHostOnly: `url='https://h'https://h'`,
		},
		{
			name:         "three single-quoted URLs, with a comma, a semicolon and nothing",
			text:         `'https://h/1?s=SECRET1','https://h/2?s=SECRET2';'https://h/3?s=SECRET3''https://h/4?s=SECRET4'`,
			want:         `'https://h/1,'https://h/2;'https://h/3'https://h/4'`,
			wantHostOnly: `'https://h,'https://h;'https://h'https://h'`,
		},
		{
			name: "an apostrophe in the query of a single-quoted URL",
			text: `'https://h/p?x=a'b-SECRET'`,
			want: `'https://h/p'`, wantHostOnly: `'https://h'`,
		},
		{
			name: "an apostrophe in the user info of a single-quoted URL",
			text: `'https://u'x:SECRETPW@h/p'`,
			want: `'https://h/p'`, wantHostOnly: `'https://h'`,
		},
		{
			name: "a quoted URL and an unquoted one without a space",
			text: `'https://h/a?x=SECRETA'https://h/b?y=SECRETB`,
			want: `'https://h/a'https://h/b`, wantHostOnly: `'https://h'https://h`,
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
	shapes := []string{
		"%s://h.example/p?q=%s", "%s://u:%s@h.example/p", "%s://h.example/p#%s", "%s://h.example/p?q=a'%s",
		"%s://u'x:%s@h.example/p", "%s://h.example/p#a'%s", "%s://h.example/p?next=https://o.example/q?k=%s",
		"%s://h.example/redirect/https://o.example/x?k=%s", "%s://h.example/p?q=%s'", "%s://h.example:443/p?q='%s",
	}
	rng := rand.New(rand.NewPCG(7, 11))

	for round := range 20000 {
		var text strings.Builder

		for piece := range 1 + rng.IntN(6) {
			text.WriteString(delimiters[rng.IntN(len(delimiters))])
			text.WriteString(words[rng.IntN(len(words))])
			text.WriteString(delimiters[rng.IntN(len(delimiters))])

			secret := fmt.Sprintf("SECRET%d", piece)
			scheme := schemes[rng.IntN(len(schemes))]

			fmt.Fprintf(&text, shapes[rng.IntN(len(shapes))], scheme, secret)
			text.WriteString(delimiters[rng.IntN(len(delimiters))])
		}

		input := message(text.String())

		assert.NotContains(t, urlredact.ErrorText(input), "SECRET", "round %d: %s", round, input)
		assert.NotContains(t, urlredact.RedactSecretPathError(input).Error(), "SECRET", "round %d", round)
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
	} {
		input := message(strings.Repeat(unit, (1<<20)/len(unit)))

		b.Run(name, func(b *testing.B) {
			for range b.N {
				_ = urlredact.ErrorText(input)
			}
		})
	}
}
