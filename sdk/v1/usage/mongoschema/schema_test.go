package mongoschema_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"go.mongodb.org/mongo-driver/v2/bson"
	"go.mongodb.org/mongo-driver/v2/mongo"
	"go.mongodb.org/mongo-driver/v2/x/mongo/driver/topology"

	"github.com/blackbirdworks/semaphore/sdk/v1/usage/mongoschema"
	"github.com/blackbirdworks/semaphore/sdk/v1/usage/store"
)

var errRefused = errors.New("dial tcp secret-host:27017: refused")

func TestCollectionsOf(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr     error
		name        string
		prefix      string
		wantBuckets string
		wantLast    string
	}{
		{name: "empty is the default", wantBuckets: "semaphore_usage_buckets", wantLast: "semaphore_usage_last"},
		{name: "a prefix", prefix: "acme_9", wantBuckets: "acme_9_buckets", wantLast: "acme_9_last"},
		{
			name: "the longest", prefix: strings.Repeat("p", mongoschema.MaxPrefix),
			wantBuckets: strings.Repeat("p", 183) + "_buckets", wantLast: strings.Repeat("p", 183) + "_last",
		},
		{
			name:    "one too long",
			prefix:  strings.Repeat("p", mongoschema.MaxPrefix+1),
			wantErr: mongoschema.ErrInvalidPrefix,
		},
		{name: "a dollar", prefix: "a$b", wantErr: mongoschema.ErrInvalidPrefix},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, err := mongoschema.CollectionsOf(tt.prefix)
			if tt.wantErr != nil {
				require.ErrorIs(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			assert.Equal(t, mongoschema.Collections{Buckets: tt.wantBuckets, Last: tt.wantLast}, got)
		})
	}
}

// The order of the fields of the _id is part of the key.
func TestKeys(t *testing.T) {
	t.Parallel()

	raw, err := bson.MarshalExtJSON(mongoschema.BucketKey("s", "h", 7, "f"), false, false)
	require.NoError(t, err)
	assert.JSONEq(t, `{"s":"s","r":"h","b":7,"f":"f"}`, string(raw))
	assert.Less(t, bytes.Index(raw, []byte(`"r"`)), bytes.Index(raw, []byte(`"b"`)), "the fields keep their order")

	raw, err = bson.MarshalExtJSON(mongoschema.LastKey("s", "f"), false, false)
	require.NoError(t, err)
	assert.JSONEq(t, `{"s":"s","f":"f"}`, string(raw))
}

func TestHoldable(t *testing.T) {
	t.Parallel()

	assert.True(t, mongoschema.Holdable("a.b$c\x00"))
	assert.True(t, mongoschema.Holdable(strings.Repeat("a", mongoschema.MaxNameBytes)))
	assert.False(t, mongoschema.Holdable(strings.Repeat("a", mongoschema.MaxNameBytes+1)))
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
			wantText: "usage: store replied 13",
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
