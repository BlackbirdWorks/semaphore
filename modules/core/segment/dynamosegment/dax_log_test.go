package dynamosegment_test

import (
	"context"
	"errors"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/service/dynamodb"
	"github.com/aws/smithy-go"
	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/testsecret"
	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/dynamosegment"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
	"github.com/blackbirdworks/semaphore/testhelpers"
)

const daxHost = "dax.cluster-secret.example:8111"

var errNoRoutes = errors.New("no routes found")

var (
	_ net.Error = networkError{}
	_ error     = buildingError{}
)

// buildingError is the error of a DAX client that is still being built (the connection package returns the same shape).
type buildingError struct{}

// networkError is a [net.Error] that can be a timeout or not.
type networkError struct{ timeout bool }

// cancelingClient is a DAX client that is still being built: the caller leaves while the call waits for it.
type cancelingClient struct {
	cancel context.CancelFunc
	armed  *atomic.Bool
}

func apiError(code, message string) error {
	return &smithy.GenericAPIError{Code: code, Message: message}
}

func (buildingError) Error() string {
	return "DAX client is not ready: " + context.DeadlineExceeded.Error()
}

func (buildingError) Unwrap() error { return context.DeadlineExceeded }

func (buildingError) NotReady() bool { return true }

func (networkError) Error() string { return "network failure at " + daxHost }

func (e networkError) Timeout() bool { return e.timeout }

func (networkError) Temporary() bool { return false }

func daxLookup(ctx context.Context, rig *daxRig) error {
	err := rig.prov.Contains(ctx, []segment.Lookup{{Segment: segHand, ID: memAlice}})
	if err != nil {
		return fmt.Errorf("lookup: %w", err)
	}

	return nil
}

func lineCount(logs *logLines, needle string) int {
	return strings.Count(logs.text(), needle)
}

// A cluster that flaps between two failure classes writes one line for each class since the last recovery, not one for
// each lookup; a recovery writes one line and starts the count again.
func TestProvider_AcceleratorLogsOncePerClass(t *testing.T) {
	t.Parallel()

	rig := newDAXRig(t)
	rig.plain.member(segHand, memAlice)

	logs := &logLines{}
	ctx := logs.context(t)
	denied := &smithy.GenericAPIError{Code: codeDenied}

	for i := range 20 {
		if i%2 == 0 {
			rig.dax.fail(errBoom)
		} else {
			rig.dax.fail(denied)
		}

		require.Error(t, daxLookup(ctx, rig))
	}

	assert.Equal(t, 2, logs.count(), "one line for each class, not one for each lookup")
	assert.Equal(t, 2, lineCount(logs, "are failing"))

	rig.dax.fail(nil)
	require.NoError(t, daxLookup(ctx, rig))

	assert.Equal(t, 3, logs.count(), "one line for the recovery")
	assert.Equal(t, 1, lineCount(logs, "work again"))

	rig.dax.fail(errBoom)
	require.Error(t, daxLookup(ctx, rig))
	require.Error(t, daxLookup(ctx, rig))

	assert.Equal(t, 4, logs.count(), "a failure after the recovery is told again, once")
	assert.Equal(
		t,
		map[string]uint64{dynamosegment.ClassUnavailable.String(): 12, dynamosegment.ClassServer.String(): 10},
		rig.prov.AcceleratorStatus().Failures,
	)
}

// The line names the cause from a fixed vocabulary, never the text of the error: the endpoint host and a value that
// looks like a credential in the error never reach the log.
func TestProvider_AcceleratorLogsTheCause(t *testing.T) {
	t.Parallel()

	secret := testsecret.Decode("ZGF4LXRva2VuLVprM3BROXJUN3ZMbTJYdw==")
	text := daxHost + " token=" + secret

	tests := []struct {
		failure   error
		name      string
		wantCause dynamosegment.Cause
	}{
		{
			name:      "no permission",
			failure:   apiError("AccessDeniedException", text),
			wantCause: dynamosegment.CauseAccessDenied,
		},
		{
			name:      "credentials refused",
			failure:   apiError("UnrecognizedClientException", text),
			wantCause: dynamosegment.CauseBadCredentials,
		},
		{
			name:      "no table",
			failure:   apiError("ResourceNotFoundException", text),
			wantCause: dynamosegment.CauseTableNotFound,
		},
		{name: "throttled", failure: apiError("ThrottledException", text), wantCause: dynamosegment.CauseThrottled},
		{
			name:      "server error",
			failure:   apiError("InternalServerError", text),
			wantCause: dynamosegment.CauseServerError,
		},
		{
			name:      "invalid request",
			failure:   apiError("ValidationException", text),
			wantCause: dynamosegment.CauseInvalidRequest,
		},
		{name: "response timeout", failure: apiError("ResponseTimeout", text), wantCause: dynamosegment.CauseTimeout},
		{
			name:      "a closed connection, named Unknown by the library",
			failure:   apiError(codeUnknown, text),
			wantCause: dynamosegment.CauseNetwork,
		},
		{name: "another code", failure: apiError("SomethingNew", text), wantCause: dynamosegment.CauseAPIError},
		{
			name:      "unknown host",
			failure:   &net.DNSError{Name: daxHost, Err: text, IsNotFound: true},
			wantCause: dynamosegment.CauseUnknownHost,
		},
		{
			name:      "connection refused",
			failure:   fmt.Errorf("%s: %w", text, syscall.ECONNREFUSED),
			wantCause: dynamosegment.CauseConnectionRefused,
		},
		{
			name:      "connection reset",
			failure:   fmt.Errorf("%s: %w", text, syscall.ECONNRESET),
			wantCause: dynamosegment.CauseConnectionReset,
		},
		{name: "network timeout", failure: networkError{timeout: true}, wantCause: dynamosegment.CauseTimeout},
		{name: "network failure", failure: networkError{}, wantCause: dynamosegment.CauseNetwork},
		{
			name:      "a deadline",
			failure:   fmt.Errorf("%s: %w", text, context.DeadlineExceeded),
			wantCause: dynamosegment.CauseTimeout,
		},
		{
			name: "no route to the cluster",
			failure: &smithy.OperationError{
				ServiceID: "dax", OperationName: "BatchGetItem", Err: fmt.Errorf("%w: %s", errNoRoutes, text),
			},
			wantCause: dynamosegment.CauseNoRoute,
		},
		{name: "unknown error", failure: fmt.Errorf("%w: %s", errBoom, text), wantCause: dynamosegment.CauseOther},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newDAXRig(t)
			rig.plain.member(segHand, memAlice)
			rig.dax.fail(tt.failure)

			logs := &logLines{}

			require.Error(t, daxLookup(logs.context(t), rig))
			assert.Equal(t, 1, logs.count())
			assert.Contains(t, logs.text(), `"cause":"`+string(tt.wantCause)+`"`)
			assert.NotContains(t, logs.text(), daxHost, "the endpoint never reaches the log")
			assert.NotContains(t, logs.text(), secret, "nothing that looks like a credential reaches the log")
			assert.NotContains(t, logs.text(), "cluster-secret")
		})
	}
}

// A client that is still being built is no failure: the state says so, nothing is logged and no request is counted.
// A client that is never built becomes a failure (class timeout, one line) after the bound, and a first answer ends it.
func TestProvider_AcceleratorStillBuilding(t *testing.T) {
	t.Parallel()

	rig := newDAXRig(t)
	rig.plain.member(segHand, memAlice)
	rig.dax.fail(buildingError{})

	logs := &logLines{}
	ctx := logs.context(t)

	require.NoError(t, rig.prov.Init(ctx), "the start never waits for DAX")

	want := segment.AcceleratorStatus{Configured: true, State: segment.AcceleratorConnecting}
	assert.Equal(t, want, rig.prov.AcceleratorStatus(), "not built is not a failure")
	assert.Zero(t, logs.count())
	assert.Equal(t, dynamosegment.ClassNone, rig.prov.Status().AcceleratorFailure)

	// a lookup that needs the cluster is unknown, and says nothing of the cluster either
	require.Error(t, daxLookup(ctx, rig))
	assert.Equal(t, want, rig.prov.AcceleratorStatus())

	// the check is repeated by the relay, within the bound it stays quiet
	rig.clock.advance(dynamosegment.AcceleratorConnectBound - time.Nanosecond)
	rig.prov.CheckAccelerator(ctx)
	assert.Equal(t, want, rig.prov.AcceleratorStatus())
	assert.Zero(t, logs.count())

	// at the bound it is a failure: class timeout, told once
	rig.clock.advance(time.Nanosecond)
	rig.prov.CheckAccelerator(ctx)

	got := rig.prov.AcceleratorStatus()
	assert.Equal(t, segment.AcceleratorFailing, got.State)
	assert.Equal(t, dynamosegment.ClassTimeout.String(), got.LastFailure)
	assert.Equal(t, uint64(0), got.Requests, "nothing was sent")
	assert.Equal(t, 1, logs.count())
	assert.Contains(t, logs.text(), `"class":"`+dynamosegment.ClassTimeout.String()+`"`)
	assert.Contains(t, logs.text(), `"cause":"`+string(dynamosegment.CauseNotReady)+`"`)

	rig.prov.CheckAccelerator(ctx)
	require.Error(t, daxLookup(ctx, rig))
	assert.Equal(t, 1, logs.count(), "told once")

	// the client is built and answers
	rig.dax.fail(nil)
	rig.prov.CheckAccelerator(ctx)
	assert.Equal(t, segment.AcceleratorOK, rig.prov.AcceleratorStatus().State)
	assert.Equal(t, 2, logs.count())
	assert.Contains(t, logs.text(), "work again")
}

// A client that is built after the start answers the next check: no failure was ever told.
func TestProvider_AcceleratorBuiltAfterTheStart(t *testing.T) {
	t.Parallel()

	rig := newDAXRig(t)
	rig.plain.member(segHand, memAlice)
	rig.dax.fail(buildingError{})

	logs := &logLines{}
	ctx := logs.context(t)

	require.NoError(t, rig.prov.Init(ctx))
	assert.Equal(t, segment.AcceleratorConnecting, rig.prov.AcceleratorStatus().State)

	rig.dax.fail(nil)
	rig.prov.CheckAccelerator(ctx)

	got := rig.prov.AcceleratorStatus()
	assert.Equal(t, segment.AcceleratorOK, got.State)
	assert.Empty(t, got.Failures)
	assert.Zero(t, logs.count(), "a start that was slow is no failure and no recovery")
}

func (c cancelingClient) BatchGetItem(
	context.Context, *dynamodb.BatchGetItemInput, ...func(*dynamodb.Options),
) (*dynamodb.BatchGetItemOutput, error) {
	if c.armed.Load() {
		c.cancel()
	}

	return nil, buildingError{}
}

func (cancelingClient) Query(
	context.Context, *dynamodb.QueryInput, ...func(*dynamodb.Options),
) (*dynamodb.QueryOutput, error) {
	return &dynamodb.QueryOutput{}, nil
}

// A caller that leaves while the client is still being built is no timeout of the cluster, even after the bound.
func TestProvider_AcceleratorCallerLeavesWhileBuilding(t *testing.T) {
	t.Parallel()

	clk := &windowClock{now: time.Date(2026, 12, 10, 12, 0, 0, 0, time.UTC)}
	plain := newFake()
	plain.member(segHand, memAlice)

	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()

	logs := &logLines{}

	var armed atomic.Bool

	prov, err := dynamosegment.New(plain, &dynamosegment.Options{
		Table: testTable, Now: clk.Now, Wait: noWait, LookupTimeout: time.Minute,
		Accelerated: cancelingClient{cancel: cancel, armed: &armed},
		Segments:    map[string]dynamosegment.SegmentOptions{segHand: {}},
	})
	require.NoError(t, err)

	// the first sighting of the pending build starts the bound, which then passes
	require.NoError(t, prov.Init(logs.context(t)))
	clk.advance(dynamosegment.AcceleratorConnectBound)
	armed.Store(true)

	lookupCtx := logctx.With(ctx, slog.New(slog.NewJSONHandler(logs, nil)))
	require.Error(t, prov.Contains(lookupCtx, []segment.Lookup{{Segment: segHand, ID: memAlice}}))

	got := prov.AcceleratorStatus()
	assert.Equal(t, segment.AcceleratorConnecting, got.State, "the caller left: no outcome of the cluster")
	assert.Empty(t, got.Failures)
	assert.Zero(t, logs.count())
}

// CheckAccelerator sends one request to the DAX client and says the state after it: a client built later, a cluster
// that fails and one that works show their true state without a lookup.
func TestProvider_CheckAccelerator(t *testing.T) {
	t.Parallel()

	tests := []struct {
		failure   error
		name      string
		wantState string
	}{
		{name: "the cluster works", wantState: segment.AcceleratorOK},
		{name: "the client is still being built", failure: buildingError{}, wantState: segment.AcceleratorConnecting},
		{name: "the cluster fails", failure: errBoom, wantState: segment.AcceleratorFailing},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newDAXRig(t)
			rig.dax.fail(buildingError{})

			ctx := t.Context()

			require.NoError(t, rig.prov.Init(ctx))
			assert.Equal(t, segment.AcceleratorConnecting, rig.prov.AcceleratorStatus().State, "after the start")

			rig.dax.fail(tt.failure)

			assert.Equal(t, tt.wantState, rig.prov.CheckAccelerator(ctx))
			assert.Equal(t, tt.wantState, rig.prov.AcceleratorStatus().State)
		})
	}
}

// A provider without DAX has nothing to check.
func TestProvider_CheckAccelerator_NoDAX(t *testing.T) {
	t.Parallel()

	prov, _ := newProvider(t, newFake(), &dynamosegment.Options{})

	assert.False(t, prov.NeedsAcceleratorCheck())
	assert.Equal(t, segment.AcceleratorIdle, prov.CheckAccelerator(t.Context()))
	assert.Equal(t, segment.AcceleratorStatus{}, prov.AcceleratorStatus())
}

// The relay sends a check while the state is not ok, and while it is ok when no lookup went through the cache since
// the last check: a lookup is as good as a check, and counts once.
func TestProvider_NeedsAcceleratorCheck(t *testing.T) {
	t.Parallel()

	tests := []struct {
		failure    error
		name       string
		checked    bool
		lookup     bool
		wantFirst  bool
		wantSecond bool
	}{
		{name: "not checked yet", wantFirst: true, wantSecond: true},
		{name: "ok after a check, no lookup since", checked: true, wantFirst: true, wantSecond: true},
		{name: "ok after a check, a lookup since", checked: true, lookup: true, wantFirst: false, wantSecond: true},
		{name: "failing after a check", checked: true, failure: errBoom, wantFirst: true, wantSecond: true},
		{
			name: "failing, a lookup since", checked: true, failure: errBoom, lookup: true,
			wantFirst: true, wantSecond: true,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newDAXRig(t)
			rig.plain.member(segHand, memAlice)
			rig.dax.fail(tt.failure)

			ctx := t.Context()

			if tt.checked {
				rig.prov.CheckAccelerator(ctx)
			}

			if tt.lookup {
				testhelpers.LogError(
					t,
					daxLookup(ctx, rig),
				) // a failing cluster fails it: only its effect on the state counts
			}

			assert.Equal(t, tt.wantFirst, rig.prov.NeedsAcceleratorCheck(), "first")
			assert.Equal(t, tt.wantSecond, rig.prov.NeedsAcceleratorCheck(), "second")
		})
	}
}

// A provider with a DAX client but no segments, or one that is closed, has nothing to check: no check, no span.
func TestProvider_NeedsAcceleratorCheck_NothingToRead(t *testing.T) {
	t.Parallel()

	tests := []struct {
		setup func(t *testing.T) *dynamosegment.Provider
		name  string
	}{
		{name: "no segments", setup: func(t *testing.T) *dynamosegment.Provider {
			t.Helper()

			plain := newFake()
			prov, _ := newProvider(t, plain, &dynamosegment.Options{
				Accelerated: newFakeDAX(plain, &windowClock{}, daxTTL),
			})

			return prov
		}},
		{name: "closed", setup: func(t *testing.T) *dynamosegment.Provider {
			t.Helper()

			rig := newDAXRig(t)
			require.NoError(t, rig.prov.Shutdown(t.Context()))

			return rig.prov
		}},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			assert.False(t, tt.setup(t).NeedsAcceleratorCheck())
		})
	}
}

// The real provider offers the accelerator to the relay when a DAX client is configured, and only then.
func TestProvider_Capabilities_Accelerator(t *testing.T) {
	t.Parallel()

	rig := newDAXRig(t)
	plain, _ := newProvider(t, newFake(), &dynamosegment.Options{})

	assert.Equal(t, rig.prov, rig.prov.Capabilities().Accelerator)
	assert.Nil(t, plain.Capabilities().Accelerator)
}

// The DAX client names a socket timeout of a call by an API error with the code ResponseTimeout (or RequestTimeout):
// the cluster did not answer in time, so the failure is of class timeout and counts as one, and it is no reply of the
// store (class server).
func TestProvider_AcceleratorCountsALibraryTimeoutAsTimeout(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name string
		code string
	}{
		{name: "response timeout", code: "ResponseTimeout"},
		{name: "request timeout", code: "RequestTimeout"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newDAXRig(t)
			rig.plain.member(segHand, memAlice)
			rig.dax.fail(apiError(tt.code, "network error"))

			require.Error(t, daxLookup(t.Context(), rig))

			assert.Equal(
				t, map[string]uint64{dynamosegment.ClassTimeout.String(): 1}, rig.prov.AcceleratorStatus().Failures,
			)
		})
	}
}
