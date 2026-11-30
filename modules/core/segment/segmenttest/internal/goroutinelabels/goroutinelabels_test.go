package goroutinelabels_test

import (
	"context"
	"crypto/rand"
	"runtime/pprof"
	"testing"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest/internal/goroutinelabels"
)

const (
	caseA    = "case-a"
	labelKey = "segmenttest"
	// dump counts, for the label of a case: a header stands for as many goroutines as it says, and the labels of a
	// goroutine can hold other labels besides ours.
	dump = `goroutine profile: total 9
3 @ 0x1 0x2
# labels: {"segmenttest":"case-a"}
#	0x1	pkg.f+0x0	file.go:1

1 @ 0x3
# labels: {"other":"x", "segmenttest":"case-a"}
#	0x3	pkg.g+0x0	file.go:2

2 @ 0x4
# labels: {"segmenttest":"case-b"}
#	0x4	pkg.h+0x0	file.go:3

2 @ 0x5
#	0x5	pkg.i+0x0	file.go:4
`
)

func TestCount(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name  string
		dump  string
		value string
		want  int
	}{
		{name: "several goroutines in one header, and one with another label", dump: dump, value: caseA, want: 4},
		{name: "another case", dump: dump, value: "case-b", want: 2},
		{name: "a case that left nothing", dump: dump, value: "case-c", want: 0},
		{name: "a label that is only the start of another", dump: dump, value: "case", want: 0},
		{name: "an empty profile", dump: "", value: caseA, want: 0},
		{
			name:  "a header without a count",
			dump:  "x @ 0x1\n# labels: {\"segmenttest\":\"case-a\"}\n",
			value: caseA,
			want:  0,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, goroutinelabels.Count(tt.dump, labelKey, tt.value))
		})
	}
}

func TestLive(t *testing.T) {
	t.Parallel()

	const workers = 3

	// a value of its own for each run (random, so unique across -count and processes): a worker of an earlier run
	// (-count) may still be on its way out, with its label
	value := "live-case-" + rand.Text()

	started := make(chan struct{})
	release := make(chan struct{})
	stopped := make(chan struct{})

	t.Cleanup(func() {
		close(release)

		for range workers {
			<-stopped
		}
	})

	for range workers {
		go pprof.Do(context.Background(), pprof.Labels(labelKey, value), func(context.Context) {
			defer func() { stopped <- struct{}{} }()

			started <- struct{}{}

			<-release
		})
	}

	for range workers {
		<-started
	}

	assert.Equal(t, workers, goroutinelabels.Live(labelKey, value))
	assert.Equal(t, 0, goroutinelabels.Live(labelKey, "other-case"))
}
