package bytesize_test

import (
	"testing"
	"unicode/utf8"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/bytesize"
)

// Only ASCII digits are digits: a digit of another script is the start of a (unknown) unit, and the text of the error
// quotes it whole.
func TestParse_NonASCIIDigits(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		text    string
		wantMsg string
	}{
		{name: "arabic-indic digit after an ascii one", text: "1٣", wantMsg: `unhandled size name "٣"`},
		{name: "fullwidth digit", text: "５MB", wantMsg: `unhandled size name "５mb"`},
		{name: "arabic-indic digits only", text: "١٢٣", wantMsg: `parsing ""`},
		{name: "ascii digits then a unit of another script", text: "12é", wantMsg: `unhandled size name "é"`},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			_, err := bytesize.Parse(tt.text)

			require.ErrorIs(t, err, bytesize.ErrInvalid)
			assert.ErrorContains(t, err, tt.wantMsg)
			assert.True(t, utf8.ValidString(err.Error()))
		})
	}
}
