package flagruntime_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/internal/relay/flagruntime"
)

const (
	docsOne     = "set-one"
	docsTwo     = "set-two"
	docsThree   = "set-three"
	docsNone    = "set-without-doc"
	docsUnknown = "set-that-is-not-there"
	docOne      = "sets/one.yaml"
	docTwo      = "sets/two.yaml"
)

func TestStatusDocsOf(t *testing.T) {
	t.Parallel()

	status := &flagruntime.Status{
		FlagSets: map[string]*flagruntime.FlagSetStatus{
			docsOne:    {Doc: docOne},
			docsTwo:    {Doc: docOne},
			docsThree:  {Doc: docTwo},
			docsNone:   {},
			"unlisted": {Doc: "sets/three.yaml"},
		},
		Public: &flagruntime.PublicStatus{Sets: []string{docsOne, docsTwo, docsThree, docsNone, "missing"}},
	}

	tests := []struct {
		name   string
		status *flagruntime.Status
		set    string
		want   []string
	}{
		{name: "a nil status has no document", status: nil, set: docsOne, want: nil},
		{name: "a named flag set has its document", status: status, set: docsThree, want: []string{docTwo}},
		{name: "a flag set without a document has none", status: status, set: docsNone, want: nil},
		{name: "an unknown name has none", status: status, set: docsUnknown, want: nil},
		{
			name: "the public name lists each document once, in the order of the sets", status: status,
			set: flagruntime.PublicName, want: []string{docOne, docTwo},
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
