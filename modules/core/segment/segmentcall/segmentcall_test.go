package segmentcall_test

import (
	"context"
	"errors"
	"fmt"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmentcall"
)

const noneName = "none"

var errDial = errors.New("dial refused")

type timeoutError struct{}

func TestClass(t *testing.T) {
	t.Parallel()

	tests := []struct {
		want  string
		class segmentcall.Class
	}{
		{noneName, segmentcall.ClassNone},
		{"canceled", segmentcall.ClassCanceled},
		{"timeout", segmentcall.ClassTimeout},
		{"unavailable", segmentcall.ClassUnavailable},
		{"server", segmentcall.ClassServer},
		{"protocol", segmentcall.ClassProtocol},
		{"invalid", segmentcall.Class(99)},
	}

	for _, tt := range tests {
		t.Run(tt.want, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, tt.class.String())
		})
	}

	assert.Equal(t, []segmentcall.Class{
		segmentcall.ClassCanceled, segmentcall.ClassTimeout, segmentcall.ClassUnavailable,
		segmentcall.ClassServer, segmentcall.ClassProtocol,
	}, segmentcall.Classes())
}

func TestAnswered(t *testing.T) {
	t.Parallel()

	err := fmt.Errorf("wrapped: %w", segmentcall.AnsweredError("store said no"))

	assert.True(t, segment.IsStoreAnswered(err))
	assert.EqualError(t, segmentcall.AnsweredError("store said no"), "store said no")
}

func TestCounters(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		obs  []segmentcall.Observation
		want segmentcall.Stats
	}{
		{name: noneName, want: segmentcall.Stats{Failures: map[string]uint64{}}},
		{
			name: "sums and failures",
			obs: []segmentcall.Observation{
				{
					Lookups:    3,
					Answered:   2,
					Unknown:    1,
					RoundTrips: 1,
					Duration:   time.Second,
					Failure:    segmentcall.ClassTimeout,
				},
				{Lookups: 2, Answered: 2, Oversized: 1, RoundTrips: 2, Duration: time.Second},
				{Lookups: 1, Unknown: 1, Failure: segmentcall.ClassTimeout},
			},
			want: segmentcall.Stats{
				Calls: 3, Lookups: 6, Answered: 4, Unknown: 2, Oversized: 1, RoundTrips: 3,
				Duration: 2 * time.Second, Failures: map[string]uint64{"timeout": 2},
			},
		},
		{
			name: "a cancelled call is counted apart from the failures of the store",
			obs: []segmentcall.Observation{
				{Lookups: 1, Unknown: 1, Failure: segmentcall.ClassCanceled},
				{Lookups: 1, Unknown: 1, Failure: segmentcall.ClassCanceled},
				{Lookups: 1, Unknown: 1, Failure: segmentcall.ClassServer},
			},
			want: segmentcall.Stats{
				Calls: 3, Lookups: 3, Unknown: 3, Canceled: 2, Failures: map[string]uint64{"server": 1},
			},
		},
		{
			name: "invalid values are ignored",
			obs: []segmentcall.Observation{
				{Lookups: -1, Answered: -1, Unknown: -1, Oversized: -1, RoundTrips: -1, Duration: -1, Failure: 99},
			},
			want: segmentcall.Stats{Calls: 1, Failures: map[string]uint64{}},
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			var counters segmentcall.Counters

			var observer segmentcall.Observer = &counters

			for _, obs := range tt.obs {
				observer.Observe(obs)
			}

			assert.Equal(t, tt.want, counters.Snapshot())
		})
	}
}

func (timeoutError) Error() string { return "i/o timeout" }

func (timeoutError) Timeout() bool { return true }

func (timeoutError) Temporary() bool { return true }

func TestClassify(t *testing.T) {
	t.Parallel()

	wrapped := func(err error) error { return fmt.Errorf("client: %w", err) }

	tests := []struct {
		err     error
		name    string
		call    segmentcall.Call
		reading segmentcall.Reading
		want    segmentcall.Class
	}{
		{name: "the caller cancelled", err: errDial, call: segmentcall.Call{Caller: context.Canceled},
			want: segmentcall.ClassCanceled},
		{name: "the error is a cancel", err: wrapped(context.Canceled), want: segmentcall.ClassCanceled},
		{name: "the context of the call was cancelled", err: errDial, call: segmentcall.Call{Timer: context.Canceled},
			want: segmentcall.ClassCanceled},
		{name: "a cancel wins over a late deadline", err: context.Canceled,
			call: segmentcall.Call{Timer: context.DeadlineExceeded}, want: segmentcall.ClassCanceled},
		{name: "the call deadline passed", err: errDial, call: segmentcall.Call{Timer: context.DeadlineExceeded},
			want: segmentcall.ClassTimeout},
		{name: "the caller deadline passed", err: errDial, call: segmentcall.Call{Caller: context.DeadlineExceeded},
			want: segmentcall.ClassCanceled},
		{name: "the caller deadline and the call deadline passed", err: context.DeadlineExceeded,
			call: segmentcall.Call{Caller: context.DeadlineExceeded, Timer: context.DeadlineExceeded},
			want: segmentcall.ClassCanceled},
		{name: "the error is a deadline", err: wrapped(context.DeadlineExceeded), want: segmentcall.ClassTimeout},
		{name: "a network timeout", err: timeoutError{}, want: segmentcall.ClassTimeout},
		{name: "a reply of the wrong shape", err: errDial, reading: segmentcall.Reading{Protocol: true},
			call: segmentcall.Call{Timer: context.DeadlineExceeded}, want: segmentcall.ClassProtocol},
		{name: "an error reply", err: errDial, reading: segmentcall.Reading{Reply: true},
			want: segmentcall.ClassServer},
		{name: "a lost connection", err: errDial, want: segmentcall.ClassUnavailable},
		{name: "a lost connection of a provider that was shut down", err: errDial, call: segmentcall.Call{Closed: true},
			want: segmentcall.ClassCanceled},
		{name: "an error reply of a provider that was shut down", err: errDial, call: segmentcall.Call{Closed: true},
			reading: segmentcall.Reading{Reply: true}, want: segmentcall.ClassServer},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, segmentcall.Classify(tt.err, tt.call, tt.reading))
		})
	}
}

func TestCallerDeadline(t *testing.T) {
	t.Parallel()

	tests := []struct {
		err  error
		name string
		want bool
	}{
		{name: "no error"},
		{name: "a cancel", err: context.Canceled},
		{name: "a deadline", err: context.DeadlineExceeded, want: true},
		{name: "a wrapped deadline", err: fmt.Errorf("x: %w", context.DeadlineExceeded), want: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.Equal(t, tt.want, segmentcall.CallerDeadline(tt.err))
		})
	}
}
