package mongoschema_test

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/topology"

	"github.com/blackbirdworks/semaphore/internal/usagekit/mongoschema"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

var errRefused = errors.New("dial tcp secret-host:27017: refused")

func TestCollectionsOf(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		prefix      string
		wantBuckets string
		wantLast    string
		wantInvalid bool
	}{
		{name: "empty is the default", wantBuckets: "semaphore_usage_buckets", wantLast: "semaphore_usage_last"},
		{name: "a prefix", prefix: "acme_9", wantBuckets: "acme_9_buckets", wantLast: "acme_9_last"},
		{
			name: "the longest", prefix: strings.Repeat("p", 183),
			wantBuckets: strings.Repeat("p", 183) + "_buckets", wantLast: strings.Repeat("p", 183) + "_last",
		},
		{
			name:        "one too long",
			prefix:      strings.Repeat("p", 184),
			wantInvalid: true,
		},
		{name: "a dollar", prefix: "a$b", wantInvalid: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, ok := mongoschema.CollectionsOf(tt.prefix)
			assert.Equal(t, !tt.wantInvalid, ok)

			if tt.wantInvalid {
				return
			}

			assert.Equal(t, mongoschema.Collections{Buckets: tt.wantBuckets, Last: tt.wantLast}, got)
		})
	}
}

// The order of the fields of the _id is part of the key: MongoDB compares embedded documents field by field, in order,
// and the writer builds the document from these names, the reader checks it against them.
func TestKeyFields(t *testing.T) {
	t.Parallel()

	assert.Equal(t, []string{"s", "r", "b", "f"}, mongoschema.BucketKeyFields())
	assert.Equal(t, []string{"s", "f"}, mongoschema.LastKeyFields())
	assert.Equal(t, "_id.s", mongoschema.PathSet)
	assert.Equal(t, "_id.f", mongoschema.PathFlag)
}

func TestHoldable(t *testing.T) {
	t.Parallel()

	assert.True(t, mongoschema.Holdable("a.b$c\x00"))
	assert.True(t, mongoschema.Holdable(strings.Repeat("a", 1024)))
	assert.False(t, mongoschema.Holdable(strings.Repeat("a", 1024+1)))
	assert.False(t, mongoschema.Holdable("bad\xff"))
}

func TestReduce(t *testing.T) {
	t.Parallel()

	tests := []struct {
		err      error
		wantIs   error
		name     string
		wantText string
	}{
		{name: "cancelled", err: fmt.Errorf("x: %w", context.Canceled), wantIs: context.Canceled},
		{name: "a deadline", err: fmt.Errorf("x: %w", context.DeadlineExceeded), wantIs: context.DeadlineExceeded},
		{
			name: "a selection that timed out", wantIs: store.ErrUnavailable,
			err: topology.ServerSelectionError{Wrapped: context.DeadlineExceeded},
		},
		{
			name:     "a reply",
			err:      mongo.CommandError{Code: 13, Message: "secret"},
			wantIs:   store.ErrReplied,
			wantText: "reply of the store: usage: store replied 13",
		},
		{name: "a reply with a negative code", err: mongo.CommandError{Code: -1}, wantIs: store.ErrUnexpectedReply},
		{name: "a reply with a huge code", err: mongo.CommandError{Code: 2_000_000}, wantIs: store.ErrUnexpectedReply},
		{name: "a broken connection", err: errRefused, wantIs: store.ErrUnavailable},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got := mongoschema.Reduce(tt.err)
			require.ErrorIs(t, got, tt.wantIs)
			assert.NotContains(t, got.Error(), "secret")

			if tt.wantText != "" {
				assert.Equal(t, tt.wantText, got.Error())
			}
		})
	}
}
