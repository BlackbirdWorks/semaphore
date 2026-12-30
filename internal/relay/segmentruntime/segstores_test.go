package segmentruntime_test

import (
	"context"
	"iter"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
	"github.com/blackbirdworks/semaphore/internal/relay/segmentruntime"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
)

const (
	rejectedNoticePrefix = "the dynamic definitions that the connections cannot serve are rejected, " +
		"the others are applied: "
	connAudiences = "audiences"
	tablePresent  = "present"
	tableAbsent   = "absent"
	kindRedis     = "redis"
)

type (
	lookupProvider   struct{ segment.NoCapabilities }
	snapshotProvider struct{}
)

func bothStore() segment.StoreCapabilities {
	return segment.StoreCapabilities{
		Provider:  lookupProvider{},
		Source:    snapshotProvider{},
		Versioner: snapshotProvider{},
	}
}

func (lookupProvider) Contains(context.Context, []segment.Lookup) error { return nil }

func (snapshotProvider) Version(context.Context, string) (string, error) { return "", nil }

func (snapshotProvider) Members(context.Context, string) iter.Seq2[string, error] {
	return func(func(string, error) bool) {}
}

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

// A dynamic definition is checked against the connection that serves it: a store whose segments are named by the
// segment name (DynamoDB) refuses a key, one that serves a key (Redis) does not.
func TestCheckDynamic(t *testing.T) {
	t.Parallel()

	stores := segmentruntime.StoreTable{
		"ddb": {Kind: "dynamodb", Capabilities: segment.StoreCapabilities{
			Provider: lookupProvider{}, Source: snapshotProvider{}, Versioner: snapshotProvider{}, RefusesKey: true,
		}},
		"rds": {Kind: kindRedis, Capabilities: bothStore()},
	}

	tests := []struct {
		name        string
		def         string
		wantReasons []string
		wantNames   []string
	}{
		{
			name: "dynamodb with no key",
			def:  "  - name: vip\n    connection: ddb\n    mode: lookup\n    layout: keys\n",
		},
		{
			name: "dynamodb with the set layout",
			def:  "  - name: vip\n    connection: ddb\n    mode: lookup\n    layout: set\n",
		},
		{
			name: "dynamodb refuses a key",
			def:  "  - name: vip\n    connection: ddb\n    mode: lookup\n    key: staff\n",
			wantReasons: []string{
				`segments[0].key: a "dynamodb" connection names the items by the segment name: remove key`,
			},
			wantNames: []string{vipName},
		},
		{
			name: "redis keeps its key",
			def:  "  - name: vip\n    connection: rds\n    mode: lookup\n    key: staff\n",
		},
		{
			name:        "a connection that does not exist",
			def:         "  - name: vip\n    connection: nope\n    mode: lookup\n",
			wantReasons: []string{`segments[0].connection: "nope" is not a connection of the bootstrap file`},
			wantNames:   []string{vipName},
		},
		{
			name: "a definition with no connection is static",
			def:  "  - name: vip\n    members: [alice]\n",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			doc, _, err := flagspec.UnmarshalSegments([]byte(segHeader + tt.def))
			require.NoError(t, err)

			got := segmentruntime.CheckDynamic(doc, stores)

			assert.Equal(t, tt.wantReasons, got.Reasons)
			assert.Equal(t, tt.wantNames, got.Names)
		})
	}

	t.Run("no connections to check against", func(t *testing.T) {
		t.Parallel()

		doc, _, err := flagspec.UnmarshalSegments(
			[]byte(segHeader + "  - name: vip\n    connection: ddb\n    mode: lookup\n"),
		)
		require.NoError(t, err)

		assert.Empty(t, segmentruntime.CheckDynamic(doc, nil).Reasons)
	})
}
