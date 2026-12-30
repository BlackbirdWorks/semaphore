package flagspec_test

import (
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/flagspec"
)

func TestUnmarshalSegments_Breaker(t *testing.T) {
	t.Parallel()

	const (
		head   = "apiVersion: semaphore/v1\nkind: Segments\nsegments:\n"
		lookup = head + "  - {name: a, connection: c, mode: lookup, breaker: "
	)

	off, two, three := false, 2, flagspec.Duration(3*time.Second)

	tests := []struct {
		name    string
		doc     string
		want    *flagspec.BreakerSettings
		wantErr string
	}{
		{name: "left out", doc: head + "  - {name: a, connection: c, mode: lookup}\n"},
		{
			name: "every field", doc: lookup + "{enabled: false, failures: 2, cooldown: 3s}}\n",
			want: &flagspec.BreakerSettings{Enabled: &off, Failures: &two, Cooldown: &three},
		},
		{name: "one field", doc: lookup + "{failures: 2}}\n", want: &flagspec.BreakerSettings{Failures: &two}},
		{name: "zero failures", doc: lookup + "{failures: 0}}\n", wantErr: "breaker.failures"},
		{name: "negative failures", doc: lookup + "{failures: -1}}\n", wantErr: "breaker.failures"},
		{name: "zero cooldown", doc: lookup + "{cooldown: 0s}}\n", wantErr: "breaker.cooldown"},
		{name: "unknown key", doc: lookup + "{failure: 1}}\n", wantErr: "unknown key"},
		{name: "flat key", doc: lookup + "{noBreaker: true}}\n", wantErr: "noBreaker"},
		{
			name: "snapshot segment", doc: head + "  - {name: a, connection: c, breaker: {failures: 2}}\n",
			wantErr: "applies to lookup mode only",
		},
		{
			name: "static segment", doc: head + "  - {name: a, members: [u], breaker: {failures: 2}}\n",
			wantErr: "a static segment has members",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			got, _, err := flagspec.UnmarshalSegments([]byte(tt.doc))
			if err == nil {
				err = flagspec.ValidateSegments(got)
			}

			if tt.wantErr != "" {
				require.ErrorContains(t, err, tt.wantErr)

				return
			}

			require.NoError(t, err)
			require.Len(t, got.Segments, 1)
			assert.Equal(t, tt.want, got.Segments[0].Breaker)
		})
	}
}
