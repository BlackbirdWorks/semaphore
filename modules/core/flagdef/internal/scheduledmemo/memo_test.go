package scheduledmemo_test

import (
	"errors"
	"runtime"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/flagdef/internal/scheduledmemo"
)

type step struct{ name string }

type flag struct{ built int }

var errBuild = errors.New("build failed")

// builder counts its calls and fails the calls whose number is in failing.
type builder struct {
	failing map[int]bool
	calls   int
}

func (b *builder) build() (*flag, error) {
	b.calls++
	if b.failing[b.calls] {
		return nil, errBuild
	}

	return &flag{built: b.calls}, nil
}

func TestMemo_Get(t *testing.T) {
	t.Parallel()

	tests := []struct {
		// failing are the numbers of the calls of the builder that fail
		failing map[int]bool
		name    string
		// dues are the due counts that are asked for, in order
		dues []int
		// want is, for each call of Get, the number of the build that its flag comes from (0 for an error)
		want []int
		// wantErrs is, for each call of Get, whether it fails
		wantErrs []bool
		// steps is the number of steps of the flag, grown the number of steps added to it after the first call
		steps, grown int
		// wantBuilds is the number of calls of the builder
		wantBuilds int
	}{
		{
			name: "a count is built once", steps: 2, dues: []int{1, 1, 1},
			want: []int{1, 1, 1}, wantErrs: []bool{false, false, false}, wantBuilds: 1,
		},
		{
			name: "each count is built once", steps: 2, dues: []int{0, 1, 2, 1, 0},
			want: []int{1, 2, 3, 2, 1}, wantErrs: []bool{false, false, false, false, false}, wantBuilds: 3,
		},
		{
			name: "an error is not memoized", steps: 1, dues: []int{1, 1, 1}, failing: map[int]bool{1: true},
			want: []int{0, 2, 2}, wantErrs: []bool{true, false, false}, wantBuilds: 2,
		},
		{
			name: "a count beyond the steps of the entry is built every time", steps: 1, dues: []int{1, 3, 3}, grown: 2,
			want: []int{1, 2, 3}, wantErrs: []bool{false, false, false}, wantBuilds: 3,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var memo scheduledmemo.Memo[step, flag]

			steps := make([]step, tt.steps, tt.steps+tt.grown)
			b := &builder{failing: tt.failing}
			got := make([]int, 0, len(tt.dues))
			gotErrs := make([]bool, 0, len(tt.dues))

			for i, due := range tt.dues {
				if i == 1 {
					steps = steps[:len(steps)+tt.grown]
				}

				built, err := memo.Get(&steps, due, b.build)

				gotErrs = append(gotErrs, err != nil)

				if built == nil {
					got = append(got, 0)

					continue
				}

				got = append(got, built.built)
			}

			assert.Equal(t, tt.want, got)
			assert.Equal(t, tt.wantErrs, gotErrs)
			assert.Equal(t, tt.wantBuilds, b.calls)
		})
	}
}

// remember gets a flag for steps that are collected when remember returns, and reports on done when the flag is.
func remember(memo *scheduledmemo.Memo[step, flag], done chan<- struct{}) {
	steps := []step{{name: "first"}}

	built, err := memo.Get(&steps, 1, func() (*flag, error) {
		f := &flag{built: 1}
		runtime.AddCleanup(f, func(c chan<- struct{}) { close(c) }, done)

		return f, nil
	})
	if err != nil || built == nil {
		close(done)
	}
}

func TestMemo_GetReleasesTheFlagsOfCollectedSteps(t *testing.T) {
	t.Parallel()

	var memo scheduledmemo.Memo[step, flag]

	done := make(chan struct{})
	remember(&memo, done)

	require.Eventually(t, func() bool {
		runtime.GC()

		select {
		case <-done:
			return true
		default:
			return false
		}
	}, 10*time.Second, 10*time.Millisecond, "the memo must not keep the flag of steps that were collected")
}

func TestMemo_Clear(t *testing.T) {
	t.Parallel()

	var memo scheduledmemo.Memo[step, flag]

	steps := []step{{name: "first"}}
	b := &builder{}

	for range 2 {
		_, err := memo.Get(&steps, 1, b.build)
		require.NoError(t, err)
	}

	require.Equal(t, 1, b.calls)

	memo.Clear()

	f, err := memo.Get(&steps, 1, b.build)
	require.NoError(t, err)
	assert.Equal(t, 2, f.built, "a cleared memo builds again")
}

func TestMemo_LenAndClear(t *testing.T) {
	t.Parallel()

	var memo scheduledmemo.Memo[step, flag]

	one, two := &[]step{{name: "a"}}, &[]step{{name: "b"}, {name: "c"}}
	build := func() (*flag, error) { return &flag{built: 1}, nil }

	assert.Equal(t, 0, memo.Len(), "a new memo holds nothing")

	for _, steps := range []*[]step{one, two, one} {
		_, err := memo.Get(steps, 0, build)
		require.NoError(t, err)
	}

	assert.Equal(t, 2, memo.Len(), "one entry for each flag, whatever the number of calls")

	memo.Clear()

	assert.Equal(t, 0, memo.Len(), "Clear forgets every flag")
	runtime.KeepAlive(one)
	runtime.KeepAlive(two)
}
