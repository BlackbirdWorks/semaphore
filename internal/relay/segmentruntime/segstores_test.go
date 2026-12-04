package segmentruntime_test

import (
	"context"
	"iter"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

func bothStore() segment.StoreCapabilities {
	return segment.StoreCapabilities{
		Provider:  lookupProvider{},
		Source:    snapshotProvider{},
		Versioner: snapshotProvider{},
	}
}

type (
	lookupProvider   struct{ segment.NoCapabilities }
	snapshotProvider struct{}
)

func (lookupProvider) Contains(context.Context, []segment.Lookup) error { return nil }

func (snapshotProvider) Version(context.Context, string) (string, error) { return "", nil }

func (snapshotProvider) Members(context.Context, string) iter.Seq2[string, error] {
	return func(func(string, error) bool) {}
}

const (
	rejectedNoticePrefix = "the dynamic definitions that the connections cannot serve are rejected, " +
		"the others are applied: "
	connAudiences = "audiences"
	tablePresent  = "present"
	tableAbsent   = "absent"
	kindRedis     = "redis"
)

func audienceDoc() string {
	return segHeader + "  - name: beta\n    members: [alice]\n  - name: audience\n    connection: " + connAudiences + "\n"
}

// A StoreTable answers for the connections it holds.
func TestStoreTable(t *testing.T) {
	t.Parallel()

	table := segmentruntime.StoreTable{tablePresent: {Kind: kindRedis, Capabilities: bothStore()}}

	tests := []struct {
		name      string
		conn      string
		wantKind  string
		wantFound bool
	}{
		{name: tablePresent, conn: tablePresent, wantKind: kindRedis, wantFound: true},
		{name: tableAbsent, conn: tableAbsent},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			facts, found := table.Store(tt.conn)
			assert.Equal(t, tt.wantFound, found)
			assert.Equal(t, tt.wantKind, facts.Kind)
		})
	}
}
