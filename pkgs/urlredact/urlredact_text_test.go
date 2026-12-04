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
			want: `a='https://h/p'b='https://h/q'`, wantHostOnly: `a='https://h'b='https://h'`,
		},
		{
			name: "two single-quoted URLs with a comma",
			text: `url='https://h/a?x=SECRETA',next='https://h/b?y=SECRETB'`,
			want: `url='https://h/a',next='https://h/b'`, wantHostOnly: `url='https://h',next='https://h'`,
		},
		{
			name:         "three single-quoted URLs, with a comma, a semicolon and nothing",
			text:         `'https://h/1?s=SECRET1','https://h/2?s=SECRET2';'https://h/3?s=SECRET3''https://h/4?s=SECRET4'`,
			want:         `'https://h/1','https://h/2';'https://h/3''https://h/4'`,
			wantHostOnly: `'https://h','https://h';'https://h''https://h'`,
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

// Whatever delimiters and words surround the URLs of a text, no secret of a URL is left in the reduced text, in both
// modes (the seed is fixed: the same texts on every run).
func TestErrorText_NoSecretWhateverTheDelimiters(t *testing.T) {
	t.Parallel()

	delimiters := []string{"'", `"`, "(", ")", "[", "]", "<", ">", ",", ";", " ", ""}
	words := []string{"fetch", "failed", "a=", "url:", "of", "x"}
	rng := rand.New(rand.NewPCG(7, 11))

	for round := range 2000 {
		var text strings.Builder

		for piece := range 1 + rng.IntN(6) {
			text.WriteString(delimiters[rng.IntN(len(delimiters))])
			text.WriteString(words[rng.IntN(len(words))])
			text.WriteString(delimiters[rng.IntN(len(delimiters))])

			secret := fmt.Sprintf("SECRET%d", piece)

			switch rng.IntN(3) {
			case 0:
				fmt.Fprintf(&text, "https://h.example/p?q=%s", secret)
			case 1:
				fmt.Fprintf(&text, "https://u:%s@h.example/p", secret)
			default:
				fmt.Fprintf(&text, "https://h.example/p#%s", secret)
			}

			text.WriteString(delimiters[rng.IntN(len(delimiters))])
		}

		assert.NotContains(t, urlredact.ErrorText(message(text.String())), "SECRET", "round %d: %s", round, text.String())
		assert.NotContains(t, urlredact.RedactSecretPathError(message(text.String())).Error(), "SECRET", "round %d", round)
	}
}
