package segbridge_test

import (
	"context"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/segbridge"
)

type report struct{ n int }

type option string

// fakeAccess answers every call with fixed values, to show which of them Func.Run passes on.
type fakeAccess struct{}

func (fakeAccess) MarkPending(context.Context, string, string) (segbridge.Mark, error) {
	return segbridge.Mark{ID: "m1", Replaced: true}, nil
}

func (fakeAccess) Record(context.Context, string, segbridge.Mark, bool) (*report, bool, error) {
	return &report{n: 7}, true, nil
}

func (fakeAccess) Unmark(context.Context, string, segbridge.Mark) error {
	return segbridge.ErrNoPendingMark
}

func (fakeAccess) BeforeWrite(func(context.Context) error) option { return "before" }

func TestFunc_Run(t *testing.T) {
	t.Parallel()

	tests := []struct {
		wantErr     error
		name        string
		wantOption  option
		wantMark    segbridge.Mark
		wantReport  report
		wantAdopted bool
	}{
		{
			name: "the function gets the access of the writer", wantMark: segbridge.Mark{ID: "m1", Replaced: true},
			wantReport: report{n: 7}, wantAdopted: true, wantErr: segbridge.ErrNoPendingMark, wantOption: "before",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var (
				run     segbridge.Op[report, option]
				ran     bool
				mark    segbridge.Mark
				rep     *report
				adopted bool
				err     error
				opt     option
			)

			run = segbridge.Func[report, option](func(acc segbridge.Access[report, option]) {
				ran = true

				ctx := t.Context()
				//nolint:errcheck // test exercises state transition or checks returned value directly
				mark, _ = acc.MarkPending(ctx, "s", "t")
				//nolint:errcheck // test exercises state transition or checks returned value directly
				rep, adopted, _ = acc.Record(ctx, "s", mark, false)
				err = acc.Unmark(ctx, "s", mark)
				opt = acc.BeforeWrite(nil)
			})

			run.Run(fakeAccess{})

			require.True(t, ran)
			assert.Equal(t, tt.wantMark, mark)
			assert.Equal(t, tt.wantReport, *rep)
			assert.Equal(t, tt.wantAdopted, adopted)
			require.ErrorIs(t, err, tt.wantErr)
			assert.Equal(t, tt.wantOption, opt)
		})
	}
}

func TestErrNoPendingMark(t *testing.T) {
	t.Parallel()

	assert.EqualError(t, segbridge.ErrNoPendingMark,
		"segments: no pending mark: pass the mark that MarkPending returned")
}
