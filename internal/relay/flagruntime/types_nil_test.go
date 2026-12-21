package flagruntime_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
	"github.com/blackbirdworks/semaphore/modules/core/flagdef"
)

const originKeyA = "a.yaml"

// A flag set that does not exist answers the questions about the segments of a flag as a flag that uses none.
func TestFlagSet_NilReceiverAnswersAsNoSegments(t *testing.T) {
	t.Parallel()

	var set *flagruntime.FlagSet

	names, requiresServer := set.SegmentUse(memberFlag)
	assert.Nil(t, names)
	assert.False(t, requiresServer)

	inlined, refusal := set.InProcess(memberFlag)
	assert.Nil(t, inlined)
	assert.Empty(t, refusal)

	assert.Equal(t, flagdef.SegmentKindGeneric, set.SegmentKind(memberFlag))
	assert.Empty(t, set.WideNumberRefusal(memberFlag))
	assert.Empty(t, set.AwaitedSnapshots())
	assert.Nil(t, set.SegmentCatalog())
	assert.Nil(t, set.SegmentCatalogFor(memberFlag))

	flag, ok := set.Flag(memberFlag)
	assert.Nil(t, flag)
	assert.False(t, ok)
}

// A flag that uses no segment is answered with nothing, and a flag set without a snapshot segment waits for none.
func TestFlagSet_FlagWithoutSegments(t *testing.T) {
	t.Parallel()

	set := inlineRuntime(t, "alice", &flagruntime.BuilderOptions{})

	inlined, refusal := set.InProcess("no-such-flag")
	assert.Nil(t, inlined)
	assert.Empty(t, refusal)

	names, requiresServer := set.SegmentUse("no-such-flag")
	assert.Empty(t, names)
	assert.False(t, requiresServer)

	assert.Empty(t, set.AwaitedSnapshots())
	assert.Empty(t, set.WideNumberRefusal(memberFlag))
}

func TestOriginOf(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name         string
		connection   string
		key          string
		otherConn    string
		otherKey     string
		wantSameHash bool
	}{
		{
			name:         "an identical place",
			connection:   "s3",
			key:          originKeyA,
			otherConn:    "s3",
			otherKey:     originKeyA,
			wantSameHash: true,
		},
		{name: "another key", connection: "s3", key: originKeyA, otherConn: "s3", otherKey: "b.yaml"},
		{name: "another connection", connection: "s3", key: originKeyA, otherConn: "gcs", otherKey: originKeyA},
		{name: "the split of the two parts counts", connection: "ab", key: "c", otherConn: "a", otherKey: "bc"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			first := flagruntime.OriginOf(tt.connection, tt.key)
			second := flagruntime.OriginOf(tt.otherConn, tt.otherKey)

			assert.NotZero(t, first)
			assert.Equal(t, tt.wantSameHash, first == second)
		})
	}

	assert.NotZero(t, flagruntime.OriginOf("", ""), "an origin is never zero")
}
