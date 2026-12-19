package dynamosegment_test

import (
	"strconv"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamosegment"
)

// benchSegment is the name of the one segment of these tests and of the single segment benchmarks.
const benchSegment = "seg"

// TestProvider_Contains_ManyIDsOfOneSet checks that the answers of several ids of one set are the same for a small
// set (read by a scan) and a large one (read through an index), whatever the order of the ids.
func TestProvider_Contains_ManyIDsOfOneSet(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		asked []string
		want  []segment.State
		size  int
	}{
		{
			name: "small set", asked: []string{"m0", "x", "m3", "m0"}, size: 4,
			want: []segment.State{segment.Member, segment.NotMember, segment.Member, segment.Member},
		},
		{
			name: "large set", size: 200, asked: []string{"m199", "x", "m0", "m100", "m200", "m199"},
			want: []segment.State{
				segment.Member, segment.NotMember, segment.Member, segment.Member, segment.NotMember, segment.Member,
			},
		},
		{
			name: "large set, one id", size: 200, asked: []string{"m5"}, want: []segment.State{segment.Member},
		},
		{name: "large set, asked past the scans that the call makes before its index", size: 200},
	}

	// the last row asks 40 ids, a member and a non-member in turn, so that the call makes the map of the set
	last := &tests[len(tests)-1]
	for i := range 20 {
		last.asked = append(last.asked, "m"+strconv.Itoa(i*9), "x"+strconv.Itoa(i))
		last.want = append(last.want, segment.Member, segment.NotMember)
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			fake := newFake()
			ids := make([]string, tt.size)

			for i := range ids {
				ids[i] = "m" + strconv.Itoa(i)
			}

			fake.set(benchSegment, ids...)

			prov, err := dynamosegment.New(fake, &dynamosegment.Options{
				Table: testTable, LookupTimeout: time.Minute, Wait: noWait,
				Segments: map[string]dynamosegment.SegmentOptions{benchSegment: {Layout: dynamosegment.LayoutSet}},
			})
			require.NoError(t, err)

			lookups := make([]segment.Lookup, len(tt.asked))
			for i, id := range tt.asked {
				lookups[i] = segment.Lookup{Segment: benchSegment, ID: id}
			}

			require.NoError(t, prov.Contains(t.Context(), lookups))

			got := make([]segment.State, len(lookups))
			for i := range lookups {
				got[i] = lookups[i].State
			}

			assert.Equal(t, tt.want, got)
		})
	}
}
