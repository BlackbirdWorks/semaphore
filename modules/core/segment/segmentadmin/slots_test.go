package segmentadmin_test

import (
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentadmin"
)

// TestSlotMap_Whole: the view has to cover every slot, or only the needed ones.
func TestSlotMap_Whole(t *testing.T) {
	t.Parallel()

	const line = "n1 h:1@0 myself,master - 0 0 1 connected "

	tests := []struct {
		name    string
		slots   string
		need    []int
		want    bool
		wantHas bool // slot 7 is served
	}{
		{name: "every slot", slots: "0-16383", want: true, wantHas: true},
		{name: "one slot missing", slots: "0-6 8-16383"},
		{name: "a single slot that is needed", slots: "7", need: []int{7}, want: true, wantHas: true},
		{name: "a needed slot missing", slots: "0-6", need: []int{7}},
		{name: "a marker of a migration covers nothing", slots: "[7->-n2]"},
		{name: "fields that are no slots are left out", slots: "x-9 3-y"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var slots segmentadmin.SlotMap

			slots.Need(tt.need...)
			slots.Add("n1", line+tt.slots+"\n")

			assert.Equal(t, tt.want, slots.Whole())
			assert.Equal(t, tt.wantHas, slots.Covers(7))
		})
	}
}
