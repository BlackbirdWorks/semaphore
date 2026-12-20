package flagspec_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
)

// A text with no YAML document in it (nothing, white space, a comment) is an empty flag file and not an error, whereas
// a second document or a syntax error is a decode error; a flag-set document with no document is of the wrong kind.
func TestUnmarshalFlags_EmptyAndMalformedDocuments(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr   error
		name      string
		in        string
		wantFlags []string
	}{
		{name: "an empty text", in: ""},
		{name: "white space", in: "  \n\n"},
		{name: "a comment", in: "# no flags yet\n"},
		{name: "one flag", in: "f: {}\n", wantFlags: []string{"f"}},
		{name: "a further YAML document", in: "f: {}\n---\ng: {}\n", wantErr: flagspec.ErrDecode},
		{name: "a syntax error", in: "f: [\n", wantErr: flagspec.ErrDecode},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			flags, _, err := flagspec.UnmarshalFlags([]byte(tt.in), flagspec.FormatYAML)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.Nil(t, flags)

				return
			}

			require.NoError(t, err)

			got := make([]string, 0, len(flags))
			for name := range flags {
				got = append(got, name)
			}

			assert.ElementsMatch(t, tt.wantFlags, got)
		})
	}
}

// The same texts read as a flag-set document: no document at all has no header, so it is of the wrong kind, and a
// syntax error or a second document is a decode error.
func TestUnmarshalFlagSet_EmptyAndMalformedDocuments(t *testing.T) {
	t.Parallel()

	const header = "apiVersion: semaphore/v1\nkind: FlagSet\n"

	tests := []struct {
		wantErr error
		name    string
		in      string
	}{
		{name: "an empty text", in: "", wantErr: flagspec.ErrWrongKind},
		{name: "a comment", in: "# nothing\n", wantErr: flagspec.ErrWrongKind},
		{name: "the header", in: header},
		{name: "a further YAML document", in: header + "---\n" + header, wantErr: flagspec.ErrDecode},
		{name: "a syntax error", in: "apiVersion: [\n", wantErr: flagspec.ErrDecode},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			doc, _, err := flagspec.UnmarshalFlagSet([]byte(tt.in))
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)
				assert.Nil(t, doc)

				return
			}

			require.NoError(t, err)
			assert.NotNil(t, doc)
		})
	}
}
