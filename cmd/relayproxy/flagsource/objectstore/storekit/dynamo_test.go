package storekit_test

import (
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/cmd/relayproxy/flagsource/objectstore/storekit"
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
		{name: "the longest", in: strings.Repeat("a", storekit.MaxDynamoTable), want: true},
		{name: "too short", in: "ab"},
		{name: "empty", in: ""},
		{name: "too long", in: strings.Repeat("a", storekit.MaxDynamoTable+1)},
		{name: "slash inside", in: "a/bc"},
		{name: "blank inside", in: "a bc"},
		{name: "currency sign inside", in: "a$bc"},
		{name: "non ASCII", in: "fläg"},
		{name: "a control character", in: "ab\nc"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, storekit.ValidDynamoTable(tt.in))
		})
	}
}
