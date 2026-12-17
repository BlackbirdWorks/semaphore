package storename_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/pkgs/storename"
)

func TestValidDynamoTable(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		in   string
		want bool
	}{
		{name: "letters", in: "dynamo", want: true},
		{name: "every allowed character", in: "aZ09_-.x", want: true},
		{name: "the shortest", in: "xyz", want: true},
		{name: "the longest", in: strings.Repeat("a", storename.MaxDynamoTable), want: true},
		{name: "too short", in: "ab"},
		{name: "empty", in: ""},
		{name: "too long", in: strings.Repeat("a", storename.MaxDynamoTable+1)},
		{name: "slash inside", in: "a/bc"},
		{name: "blank inside", in: "a bc"},
		{name: "currency sign inside", in: "a$bc"},
		{name: "non ASCII", in: "fläg"},
		{name: "a control character", in: "ab\nc"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, storename.ValidDynamoTable(tt.in))
		})
	}
}
