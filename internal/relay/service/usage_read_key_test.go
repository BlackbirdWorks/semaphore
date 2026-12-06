package service_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/service"
)

func TestUsageReplyKey(t *testing.T) {
	t.Parallel()

	tests := []struct {
		kind    string
		wantKey string
	}{
		{kind: "postgresql", wantKey: "sqlstate"},
		{kind: "mongodb", wantKey: "code"},
		{kind: "redis", wantKey: "reply"},
		{kind: "valkey", wantKey: "reply"},
		{kind: "", wantKey: "reply"},
	}

	for _, tt := range tests {
		t.Run(tt.kind, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.wantKey, service.UsageReplyKey(tt.kind))
		})
	}
}
