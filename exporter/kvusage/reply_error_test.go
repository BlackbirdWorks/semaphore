package kvusage_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/exporter/kvusage"
)

// TestNewReplyError: the code of a reply is the code word it begins with; a reply with none is UNKNOWN and never ERR,
// so that a proxy's text is not mistaken for a refusal for good.
const errCode = "ERR"

func TestNewReplyError(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		text string
		want string
	}{
		{name: "a real ERR reply", text: "ERR unknown command", want: errCode},
		{name: "ERR alone", text: "ERR", want: errCode},
		{name: "a code word", text: "OOM command not allowed", want: "OOM"},
		{name: "a proxy's text", text: "upstream timeout", want: kvusage.CodeUnknown},
		{name: "a dash", text: "-", want: kvusage.CodeUnknown},
		{name: "empty", text: "", want: kvusage.CodeUnknown},
		{name: "a word that only starts with ERR", text: "ERRX nope", want: "ERRX"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.EqualError(t, kvusage.NewReplyError(tt.text), tt.want)
		})
	}
}
