package service_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/service"
)

// replyKey is the key for a kind that is not PostgreSQL or MongoDB.
const replyKey = "reply"

func TestUsageReplyKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		kind    string
		wantKey string
	}{
		{kind: "postgresql", wantKey: "sqlstate"},
		{kind: "mongodb", wantKey: "mongocode"},
		{kind: "redis", wantKey: replyKey},
		{kind: "valkey", wantKey: replyKey},
		{kind: "", wantKey: replyKey},
	}

	for _, tt := range tests {
		t.Run(tt.kind, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.wantKey, service.UsageReplyKey(tt.kind))
		})
	}
}
