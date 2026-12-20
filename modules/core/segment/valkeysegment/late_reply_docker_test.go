//go:build docker

package valkeysegment_test

import (
	"context"
	"crypto/tls"
	"errors"
	"fmt"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"net"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
)

const (
	lateMembers    = 64
	lateGoroutines = 8
	lateCalls      = 5000
	lateBatch      = 3
	lateDelayStep  = 700 * time.Microsecond
	lateDelayMod   = 5
)

// slowReadConn delays every read of the connection, so that a reply reaches the client some time after the server
// wrote it: a call that is cancelled in that time leaves its command waiting for its reply.
type slowReadConn struct {
	net.Conn

	reads int
}

// lateOutcome counts how the calls of the stress ended.
type lateOutcome struct {
	completed atomic.Int64
	cancelled atomic.Int64
	wrong     atomic.Int64
}

func (c *slowReadConn) Read(buf []byte) (int, error) {
	c.reads++
	time.Sleep(time.Duration(c.reads%lateDelayMod) * lateDelayStep)

	got, err := c.Conn.Read(buf)
	if err != nil {
		return got, fmt.Errorf("read: %w", err)
	}

	return got, nil
}

// lateMember is the id of the member that a call asks for: the even ones are in the set.
func lateMember(n int) (string, segment.State) {
	if n%2 == 0 {
		return fmt.Sprintf("m%d", n), segment.Member
	}

	return fmt.Sprintf("m%d", n), segment.NotMember
}

// lateCall runs one call that is cancelled after a short time and checks every answer of it against its own member.
func lateCall(prov *valkeysegment.Provider, worker, round int, out *lateOutcome) {
	lookups := make([]segment.Lookup, lateBatch)
	want := make([]segment.State, lateBatch)

	for pos := range lookups {
		var id string

		id, want[pos] = lateMember((worker*131 + round*7 + pos*3) % lateMembers)
		lookups[pos] = lk(segBeta, id)
	}

	ctx, cancel := context.WithTimeout(context.Background(), time.Duration((worker+round)%9)*time.Millisecond)
	err := prov.Contains(ctx, lookups)

	cancel()

	if err != nil {
		// a reply that is not the one of its command (a late reply taken for another call) is a protocol error: it is
		// not a cancel, so it counts as wrong; a connection closed under the calls (auto) is unavailable and allowed
		var lookupErr *valkeysegment.LookupError
		if !errors.As(err, &lookupErr) || lookupErr.Class == valkeysegment.ClassProtocol {
			out.wrong.Add(1)

			return
		}

		out.cancelled.Add(1)

		return
	}

	out.completed.Add(1)

	for pos := range lookups {
		if lookups[pos].State != want[pos] {
			out.wrong.Add(1)
		}
	}
}

// runLateReply runs the stress of the late replies against a real server in one mode and one transaction setting.
func runLateReply(t *testing.T, mode valkeysegment.Pipelining, atomicOn bool) {
	t.Helper()

	srv := startServerImage(t, valkeyImage)
	opt := srv.option(plainDial)
	opt.DialCtxFn = func(ctx context.Context, addr string, dialer *net.Dialer, _ *tls.Config) (net.Conn, error) {
		conn, err := plainDial(ctx, addr, dialer)
		if err != nil {
			return nil, err
		}

		return &slowReadConn{Conn: conn}, nil
	}

	members := make([]string, 0, lateMembers/2+1)

	for n := 0; n < lateMembers; n += 2 {
		members = append(members, fmt.Sprintf("m%d", n))
	}

	load(t, seed(t, opt), keyBeta, members...)

	prov := e2eProvider(t, opt, &valkeysegment.Options{
		MissingKey: valkeysegment.MissingUnknown, Timeout: e2eTimeout, Atomic: &atomicOn,
		Pipelining: mode,
		Segments:   map[string]valkeysegment.SegmentOptions{segBeta: {Key: keyBeta}},
		Observer:   nil,
		Logger:     nil,
		Tracing: tracing.Providers{
			TracerProvider: nil,
			MeterProvider:  nil,
			Propagator:     nil,
		},
		Now:              nil,
		Reconnects:       nil,
		KeyPrefix:        "",
		MaxIDBytes:       0,
		BlockingPipeline: 0,
		ConnWriteTimeout: 0,
		ConnectTimeout:   0,
		Retry:            false,
	})
	require.NoError(t, prov.Init(context.Background()))

	var (
		out lateOutcome
		wg  sync.WaitGroup
	)

	for worker := range lateGoroutines {
		wg.Go(func() {
			for round := range lateCalls / lateGoroutines {
				lateCall(prov, worker, round, &out)
			}
		})
	}

	wg.Wait()

	assert.Zero(t, out.wrong.Load(), "a completed lookup answered for another member")
	assert.Positive(t, out.completed.Load(), "some calls completed")
	assert.Positive(t, out.cancelled.Load(), "some calls were cancelled in flight")

	// the pipeline is in step after all of it: a fresh call answers for itself
	lookups := []segment.Lookup{lk(segBeta, "m2"), lk(segBeta, "m3")}
	require.NoError(t, prov.Contains(context.Background(), lookups))
	assert.Equal(t, []segment.State{segment.Member, segment.NotMember}, states(lookups))
}

// Under always a call that is cancelled while its reply is on the way leaves the command in the pipeline of the
// client; under auto the timeout of a call with a deadline closes the connection. Either way the reply that comes
// later is read for that command and thrown away, and the call after it gets its own reply. Every lookup that
// completes answers for its own member, with one connection shared by all goroutines, replies that arrive late, and
// calls cancelled before and after the write.
func TestE2E_ALateReplyOfACancelledCallIsNotTheAnswerOfAnother(t *testing.T) {
	t.Parallel()

	for _, mode := range []valkeysegment.Pipelining{valkeysegment.PipeliningAlways, valkeysegment.PipeliningAuto} {
		for _, atomicOn := range []bool{true, false} {
			t.Run(fmt.Sprintf("%s/atomic=%t", mode, atomicOn), func(t *testing.T) {
				t.Parallel()

				runLateReply(t, mode, atomicOn)
			})
		}
	}
}
