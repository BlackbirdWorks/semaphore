package flagruntime_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
)

func TestStatusDocsOf(t *testing.T) {
	t.Parallel()

	status := &flagruntime.Status{
		FlagSets: map[string]*flagruntime.FlagSetStatus{
			"alpha":    {Doc: "sets/one.yaml"},
			"beta":     {Doc: "sets/one.yaml"},
			"gamma":    {Doc: "sets/two.yaml"},
			"no-doc":   {},
			"unlisted": {Doc: "sets/three.yaml"},
		},
		Public: &flagruntime.PublicStatus{Sets: []string{"alpha", "beta", "gamma", "no-doc", "missing"}},
	}

	tests := []struct {
		name   string
		status *flagruntime.Status
		set    string
		want   []string
	}{
		{name: "a nil status has no document", status: nil, set: "alpha", want: nil},
		{name: "a named flag set has its document", status: status, set: "gamma", want: []string{"sets/two.yaml"}},
		{name: "a flag set without a document has none", status: status, set: "no-doc", want: nil},
		{name: "an unknown name has none", status: status, set: "nothing", want: nil},
		{
			name: "the public name lists each document once, in the order of the sets", status: status,
			set: flagruntime.PublicName, want: []string{"sets/one.yaml", "sets/two.yaml"},
		},
		{
			name: "the public name without a public status has none", status: &flagruntime.Status{},
			set: flagruntime.PublicName, want: nil,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.status.DocsOf(tt.set))
		})
	}
}
