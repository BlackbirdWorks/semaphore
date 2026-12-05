package objectstore_test

import (
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
)

func TestPageSize(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		limit int
		want  int
	}{
		{name: "zero is the largest page", limit: 0, want: objectstore.MaxPage},
		{name: "negative is the largest page", limit: -5, want: objectstore.MaxPage},
		{name: "a small limit is kept", limit: 7, want: 7},
		{name: "the largest page is kept", limit: objectstore.MaxPage, want: objectstore.MaxPage},
		{name: "above the largest page is cut", limit: objectstore.MaxPage + 1, want: objectstore.MaxPage},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, objectstore.PageSize(tt.limit))
		})
	}
}

func TestNoHead(t *testing.T) {
	t.Parallel()

	var none objectstore.NoHead

	entry, err := none.Head(t.Context(), "flags.json")

	assert.False(t, none.CanHead())
	require.ErrorIs(t, err, objectstore.ErrHeadUnsupported)
	assert.Equal(t, objectstore.ListEntry{}, entry)
}
