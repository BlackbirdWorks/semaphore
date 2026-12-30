package connectcheck_test

import (
	"bytes"
	"context"
	"crypto/tls"
	"encoding/base64"
	"fmt"
	"log/slog"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"syscall"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/pkgs/connectcheck"
	"github.com/blackbirdworks/semaphore/pkgs/logctx"
)

const (
	kindValkey = "valkey"
	endpoint   = "h:1"
	warnLevel  = "level=WARN"
	classOther = "error=other"
	notPassed  = "check passed"
)

// testError is an error with a text that the test builds.
type testError string

type syncBuffer struct {
	buf bytes.Buffer
	mu  sync.Mutex
}

func (e testError) Error() string { return string(e) }

func (b *syncBuffer) Write(p []byte) (int, error) {
	b.mu.Lock()
	defer b.mu.Unlock()

	n, err := b.buf.Write(p)
	if err != nil {
		return n, fmt.Errorf("buffer: %w", err)
	}

	return n, nil
}

func (b *syncBuffer) String() string {
	b.mu.Lock()
	defer b.mu.Unlock()

	return b.buf.String()
}

func logged(buf *syncBuffer) context.Context {
	log := slog.New(slog.NewTextHandler(buf, &slog.HandlerOptions{
		Level: slog.LevelDebug,
		ReplaceAttr: func(_ []string, a slog.Attr) slog.Attr {
			if a.Key == slog.TimeKey || a.Key == "duration" {
				return slog.Attr{}
			}

			return a
		},
	}))

	return logctx.With(context.Background(), log)
}

func TestRunOutcomes(t *testing.T) {
	t.Parallel()

	secret := string(mustDecode(t, "aHVudGVyMi1zZWNyZXQ=")) // built from base64, never a literal

	tests := map[string]struct {
		check      func(context.Context) error
		notChecked string
		want       string
	}{
		"not checked": {
			notChecked: "a webhook has no call that delivers nothing",
			want: `level=INFO msg="connection not checked" connection=c kind=valkey endpoint=h:1 ` +
				`reason="a webhook has no call that delivers nothing"`,
		},
		"passed": {
			check: func(context.Context) error { return nil },
			want:  `level=INFO msg="connection check passed" connection=c kind=valkey endpoint=h:1`,
		},
		"refused": {
			check: func(context.Context) error { return &net.OpError{Op: "dial", Err: syscall.ECONNREFUSED} },
			want:  `level=WARN msg="connection check failed" connection=c kind=valkey endpoint=h:1`,
		},
		"dns": {
			check: func(context.Context) error { return &net.DNSError{Name: secret, Err: "no such host"} },
			want:  `error=dns`,
		},
		"tls": {
			check: func(context.Context) error { return tls.RecordHeaderError{Msg: secret} },
			want:  `error=tls`,
		},
		"adapter class": {
			check: func(context.Context) error { return connectcheck.Fail(connectcheck.ClassAuth) },
			want:  `error=auth`,
		},
		"other": {
			check: func(context.Context) error { return testError("dial " + secret) },
			want:  `error=other cause="the check failed (error type connectcheck_test.testError)"`,
		},
		"other with a reply code": {
			check: func(context.Context) error {
				return connectcheck.FailBecause(connectcheck.ClassOther, testError("MOVED 3999 "+secret+":6380"))
			},
			want: `error=other cause="the check failed (reply MOVED)"`,
		},
		"other from an adapter without detail": {
			check: func(context.Context) error { return connectcheck.Fail(connectcheck.ClassOther) },
			want:  `error=other cause="the check failed"`,
		},
		"panic": {
			check: func(context.Context) error { panic(secret) },
			want:  classOther,
		},
		"skipped": {
			check: nil,
			want:  `level=DEBUG msg="connection check skipped: checked on first use"`,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			buf := &syncBuffer{}
			connectcheck.Run(logged(buf), []connectcheck.Target{
				{
					Name: "c", Kind: kindValkey, Endpoint: endpoint, Check: tt.check, NotChecked: tt.notChecked,
					Bound: 50 * time.Millisecond, RetryEvery: time.Millisecond,
				},
			}, nil)

			out := buf.String()
			assert.Contains(t, out, tt.want)
			assert.Contains(t, out, "connections checked")
			assert.NotContains(t, out, secret, "no secret in any line")
			assert.Equal(t, 1, strings.Count(out, "connection=c"), "one result line per connection")
		})
	}
}

func TestRunSettlesBeforeItLogs(t *testing.T) {
	t.Parallel()

	refused := func() error { return &net.OpError{Op: "dial", Err: syscall.ECONNREFUSED} }

	tests := map[string]struct {
		want     string
		wantNot  string
		refusals int
	}{
		"a store that connects at the fifth try": {
			refusals: 4,
			want:     `level=INFO msg="connection check passed" connection=c kind=valkey endpoint=h:1 attempts=5`,
			wantNot:  warnLevel,
		},
		"a store that never connects": {
			refusals: -1,
			want:     `level=WARN msg="connection check failed" connection=c kind=valkey endpoint=h:1`,
			wantNot:  "level=INFO msg=\"connection check passed",
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			var (
				buf     = &syncBuffer{}
				tries   int
				settled int
			)

			connectcheck.Run(logged(buf), []connectcheck.Target{{
				Name: "c", Kind: kindValkey, Endpoint: endpoint, Bound: 100 * time.Millisecond,
				RetryEvery: time.Millisecond,
				Settled:    func() { settled++ },
				Check: func(context.Context) error {
					tries++
					if tt.refusals < 0 || tries <= tt.refusals {
						return refused()
					}

					return nil
				},
			}}, nil)

			out := buf.String()
			assert.Contains(t, out, tt.want)
			assert.NotContains(t, out, tt.wantNot)
			assert.Equal(t, 1, strings.Count(out, "connection=c"), "one line, not one per try")
			assert.Equal(t, 1, settled)
			assert.Contains(t, out, "attempts=")
		})
	}
}

func TestRunHangPastBound(t *testing.T) {
	t.Parallel()

	buf := &syncBuffer{}

	var got []*connectcheck.Result

	connectcheck.Run(logged(buf), []connectcheck.Target{{
		Name: "slow", Kind: "s3", Bound: 20 * time.Millisecond,
		Check: func(ctx context.Context) error {
			<-ctx.Done()

			return ctx.Err()
		},
	}}, func(r *connectcheck.Result) { got = append(got, r) })

	require.Len(t, got, 1)
	assert.Equal(t, connectcheck.ResultFailed, got[0].Result)
	assert.Equal(t, connectcheck.ClassTimeout, got[0].Class)
	assert.Contains(t, buf.String(), "error=timeout")
}

// A failure that the target recorded itself (Target.Last) is not turned into a timeout when the bound ends.
func TestRunKeepsTheFailureOfTheTarget(t *testing.T) {
	t.Parallel()

	tests := map[string]struct {
		last      func() error
		wantClass connectcheck.Class
	}{
		"a recorded failure of another class stays": {
			last:      func() error { return connectcheck.FailBecause(connectcheck.ClassOther, errClosing) },
			wantClass: connectcheck.ClassOther,
		},
		"no recorded failure is a timeout": {
			last:      func() error { return nil },
			wantClass: connectcheck.ClassTimeout,
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()

			var got []*connectcheck.Result

			connectcheck.Run(logged(&syncBuffer{}), []connectcheck.Target{{
				Name: "c", Kind: kindValkey, Endpoint: endpoint, Bound: 20 * time.Millisecond, Last: tt.last,
				Check: func(ctx context.Context) error {
					<-ctx.Done()

					return ctx.Err()
				},
			}}, func(r *connectcheck.Result) { got = append(got, r) })

			require.Len(t, got, 1)
			assert.Equal(t, tt.wantClass, got[0].Class)
		})
	}
}

func TestRunShutdownIsPromptAndSilent(t *testing.T) {
	t.Parallel()

	buf := &syncBuffer{}
	ctx, cancel := context.WithCancel(logged(buf))
	started := make(chan struct{})

	done := make(chan struct{})

	go func() {
		defer close(done)

		connectcheck.Run(ctx, []connectcheck.Target{{
			Name: "hang", Kind: kindValkey, Bound: time.Hour,
			Check: func(ctx context.Context) error {
				close(started)
				<-ctx.Done()

				return ctx.Err()
			},
		}}, nil)
	}()

	<-started
	cancel()
	<-done

	assert.NotContains(t, buf.String(), "connection check")
}

func TestClassOfTagKeepsSentinel(t *testing.T) {
	t.Parallel()

	sentinel := testError("store unavailable")
	err := connectcheck.Tag(sentinel, &net.DNSError{Err: "no such host"})

	require.ErrorIs(t, err, sentinel)
	assert.Equal(t, "store unavailable", err.Error())
	assert.Equal(t, connectcheck.ClassDNS, connectcheck.ClassOf(err))
	assert.Equal(t, connectcheck.ClassTimeout, connectcheck.ClassOf(context.DeadlineExceeded))
	assert.NotEmpty(t, connectcheck.Cause("unknown"))
}

func mustDecode(t *testing.T, s string) []byte {
	t.Helper()

	out, err := base64.StdEncoding.DecodeString(s)
	require.NoError(t, err)

	return out
}

// A failure that waiting can cure (a reset, LOADING, any other answer of a store that is still starting) is tried again
// until the bound; only a refused login and a failed TLS verification end the check at once. A check that ends at its
// bound tells the last cause, not a timeout.
func TestRunRetriesUntilTheBound(t *testing.T) {
	t.Parallel()

	reset := func() error { return &net.OpError{Op: opRead, Err: syscall.ECONNRESET} }
	loading := func() error {
		return connectcheck.FailBecause(connectcheck.ClassOther, testError("LOADING Valkey is loading the dataset"))
	}

	tests := map[string]struct {
		failure  func() error
		want     string
		wantNot  string
		failures int32
		tries    int32
		// skip is a check of a connection that does not wait at start-up: only refused, dns and timeout are tried again
		skip bool
	}{
		"skip: LOADING ends at once": {
			failure: loading, failures: -1, tries: 1, skip: true,
			want: classOther, wantNot: notPassed,
		},
		"skip: reset ends at once": {
			failure: reset, failures: -1, tries: 1, skip: true,
			want: classOther, wantNot: notPassed,
		},
		"reset, then ok inside the bound": {
			failure: reset, failures: 3, tries: 4,
			want: `level=INFO msg="connection check passed"`, wantNot: warnLevel,
		},
		"LOADING, then ok inside the bound": {
			failure: loading, failures: 3, tries: 4,
			want: `level=INFO msg="connection check passed"`, wantNot: warnLevel,
		},
		"wrong password: ends at once": {
			failure: func() error { return connectcheck.Fail(connectcheck.ClassAuth) }, failures: -1, tries: 1,
			want: `error=auth`, wantNot: notPassed,
		},
		"certificate refused: ends at once": {
			failure: func() error { return connectcheck.Fail(connectcheck.ClassTLS) }, failures: -1, tries: 1,
			want: `error=tls`, wantNot: notPassed,
		},
		"missing permission: ends at once": {
			failure: func() error { return connectcheck.Fail(connectcheck.ClassPermission) }, failures: -1, tries: 1,
			want: `error=permission`, wantNot: notPassed,
		},
		"skip: missing permission ends at once": {
			failure: func() error { return connectcheck.Fail(connectcheck.ClassPermission) }, failures: -1, tries: 1,
			skip: true, want: `error=permission`, wantNot: notPassed,
		},
		"reset for ever: the bound ends it with the last cause": {
			failure: reset, failures: -1, tries: -1,
			want: classOther, wantNot: "error=timeout",
		},
		"LOADING for ever: the bound ends it with the last cause": {
			failure: loading, failures: -1, tries: -1,
			want: `error=other cause="the check failed (reply LOADING)"`, wantNot: "error=timeout",
		},
	}

	for name, tt := range tests {
		t.Run(name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				var (
					buf   = &syncBuffer{}
					tries atomic.Int32
				)

				connectcheck.Run(logged(buf), []connectcheck.Target{{
					Name: "c", Kind: kindValkey, Endpoint: endpoint, Bound: time.Minute, RetryEvery: time.Second,
					Gated: !tt.skip,
					Check: func(context.Context) error {
						if n := tries.Add(1); tt.failures < 0 || n <= tt.failures {
							return tt.failure()
						}

						return nil
					},
				}}, nil)

				out := buf.String()
				assert.Contains(t, out, tt.want)
				assert.NotContains(t, out, tt.wantNot)
				assert.Equal(t, 1, strings.Count(out, "connection=c"), "one result line")

				if tt.tries > 0 {
					assert.Equal(t, tt.tries, tries.Load())
				} else {
					assert.Greater(t, tries.Load(), int32(1), "tried again until the bound")
				}
			})
		})
	}
}

// A check that fails with a class before its bound keeps that class when the report is slow: the clock that passes the
// bound while the target gives its attributes (After) does not turn the failure of the check into a timeout.
func TestRun_SlowReportKeepsTheClass(t *testing.T) {
	t.Parallel()

	synctest.Test(t, func(t *testing.T) {
		buf := &syncBuffer{}

		connectcheck.Run(logged(buf), []connectcheck.Target{{
			Name: "c", Kind: kindValkey, Endpoint: endpoint, Bound: time.Minute,
			Check: func(context.Context) error { return connectcheck.Fail(connectcheck.ClassOther) },
			After: func() []slog.Attr {
				//idioms:allow nosleep: fake-clock sleep inside synctest.Test composite literal callback
				time.Sleep(2 * time.Minute)

				return nil
			},
		}}, nil)

		out := buf.String()
		assert.Contains(t, out, classOther)
		assert.NotContains(t, out, "error=timeout")
		assert.Equal(t, 1, strings.Count(out, "connection=c"), "one result line")
	})
}
