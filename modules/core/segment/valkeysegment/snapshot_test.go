package valkeysegment_test

import (
	"context"
	"errors"
	"strconv"
	"testing"
	"testing/synctest"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/valkey-io/valkey-go"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/segmenttest"
	"github.com/blackbirdworks/semaphore/modules/core/segment/snapshot"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
	"github.com/blackbirdworks/semaphore/pkgs/tracing"
	"github.com/blackbirdworks/semaphore/testhelpers"
)

const (
	snapAlpha  = "alpha"
	snapVerKey = "seg:alpha:version"
	snapSetKey = "seg:{alpha}"
)

const (
	nameSScan = "SSCAN"
	nameGet   = "GET"
	notNumber = "the cursor of a scan reply is not a number"
	notList   = "not a cursor and a list of strings"
	notAList  = ":7\r\n" // an integer reply
)

// snapServer starts a stub server and a provider with the version key of every segment of the suite.
func snapServer(tb testing.TB, miss valkeysegment.MissingKey) (*stubServer, *valkeysegment.Provider) {
	tb.Helper()

	srv := newInMemoryStubServer(tb)
	segs := map[string]valkeysegment.SegmentOptions{}

	for _, name := range segmenttest.SnapshotSegments() {
		segs[name] = valkeysegment.SegmentOptions{Key: "seg:{" + name + "}", VersionKey: "seg:" + name + ":version"}
	}

	segs["keyed"] = valkeysegment.SegmentOptions{Layout: valkeysegment.LayoutKeys, Key: "k:"}
	segs["nover"] = valkeysegment.SegmentOptions{}

	prov, err := valkeysegment.Dial(
		srv.clientOption(),
		&valkeysegment.Options{
			Segments:   segs,
			MissingKey: miss,
			Observer:   nil,
			Atomic:     nil,
			Logger:     nil,
			Tracing: tracing.Providers{
				TracerProvider: nil,
				MeterProvider:  nil,
				Propagator:     nil,
			},
			Now:              nil,
			Reconnects:       nil,
			KeyPrefix:        "",
			Pipelining:       "",
			MaxIDBytes:       0,
			Timeout:          0,
			BlockingPipeline: 0,
			ConnWriteTimeout: 0,
			ConnectTimeout:   0,
			Retry:            false,
		},
	)
	require.NoError(tb, err)

	tb.Cleanup(func() {
		srv.Release()

		ctx, cancel := context.WithTimeout(context.Background(), shutdownBound)
		defer cancel()

		require.NoError(tb, prov.Shutdown(ctx))
	})

	return srv, prov
}

func seedOf(srv *stubServer) segmenttest.Seed {
	return func(name string, ids []string) error {
		srv.seed(name, ids)

		return nil
	}
}

//nolint:paralleltest // the suite measures the allocations of the whole process in one case
func TestSnapshotSourceSuite(t *testing.T) {
	segmenttest.RunSnapshotSource(t, func() (segmenttest.SnapshotFixture, error) {
		srv, prov := snapServer(t, "")

		return segmenttest.SnapshotFixture{Source: prov, Seed: seedOf(srv), NoEmptySet: true}, nil
	})
}

func TestVersionerSuite(t *testing.T) {
	t.Parallel()

	segmenttest.RunVersioner(t, func() (segmenttest.VersionerFixture, error) {
		srv, prov := snapServer(t, "")

		return segmenttest.VersionerFixture{Versioner: prov, Seed: seedOf(srv)}, nil
	})
}

func TestMembersArePagedWithSSCAN(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		srv, prov := snapServer(t, "")
		srv.pageSize = 3
		srv.seed(snapAlpha, []string{"a", "b", "c", "d", "e", "f", "g"})

		var got []string

		for id, err := range prov.Members(context.Background(), snapAlpha) {
			require.NoError(t, err)

			got = append(got, id)
		}

		assert.ElementsMatch(t, []string{"a", "b", "c", "d", "e", "f", "g"}, got)
		assert.Equal(t, 3, srv.count("sscan"), "7 members in pages of 3 are 3 pages")
	})
}

func TestASegmentWithNoMemberIsMissingWhateverTheProviderPolicy(t *testing.T) {
	t.Parallel()

	for _, miss := range []valkeysegment.MissingKey{"", valkeysegment.MissingUnknown, valkeysegment.MissingNotMember} {
		t.Run(string(miss), func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				_, prov := snapServer(t, miss)

				var items []string

				for id, err := range prov.Members(context.Background(), snapAlpha) {
					items = append(items, id)

					require.ErrorIs(t, err, segment.ErrSegmentMissing)
				}

				assert.Equal(t, []string{""}, items, "one element, the error")
			})
		})
	}
}

func firstError(seq func(func(string, error) bool)) error {
	var out error

	seq(func(_ string, err error) bool {
		out = err

		return err == nil
	})

	return out
}

func TestSnapshotRefusalsAndVersion(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		srv, prov := snapServer(t, "")
		ctx := context.Background()

		require.ErrorIs(t, firstError(prov.Members(ctx, "keyed")), valkeysegment.ErrSnapshotLayout)
		require.ErrorIs(t, firstError(prov.Members(ctx, "ghost-set")), segment.ErrSegmentMissing)

		_, err := prov.Version(ctx, "nover")
		require.ErrorIs(t, err, valkeysegment.ErrNoVersionKey)

		_, err = prov.Version(ctx, "ghost-set")
		require.ErrorIs(t, err, segment.ErrSegmentMissing)

		absent, err := prov.Version(ctx, snapAlpha)
		require.NoError(t, err)
		assert.Equal(t, segment.AbsentVersion, absent, "a missing version key is the absent token, not an error")

		srv.mu.Lock()
		srv.values[snapVerKey] = "v42"
		srv.mu.Unlock()

		token, err := prov.Version(ctx, snapAlpha)
		require.NoError(t, err)
		assert.Equal(t, "v:v42", token)
	})
}

func TestSnapshotFailures(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		srv, prov := snapServer(t, "")
		ctx := context.Background()

		srv.answerOnly("GET", "$abc\r\n")

		_, err := prov.Version(ctx, snapAlpha)
		require.Error(t, err, "a reply that is not RESP fails the call")

		srv.answerOnly("SSCAN", "+nope\r\n")
		require.Error(t, firstError(prov.Members(ctx, snapAlpha)), "a reply of the wrong shape fails the stream")

		require.NoError(t, prov.Shutdown(ctx))

		_, err = prov.Version(ctx, snapAlpha)
		require.ErrorIs(t, err, valkeysegment.ErrClosed)
		require.ErrorIs(t, firstError(prov.Members(ctx, snapAlpha)), valkeysegment.ErrClosed)
	})
}

func TestTheDefaultMeaningOfAMissingSetIsNoMember(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		miss      valkeysegment.MissingKey
		wantState segment.State
	}{
		{name: "default", miss: "", wantState: segment.NotMember},
		{name: "notMember", miss: valkeysegment.MissingNotMember, wantState: segment.NotMember},
		{name: "unknown opt-in", miss: valkeysegment.MissingUnknown, wantState: segment.Unknown},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				_, prov := snapServer(t, tt.miss) // no set exists in the store
				lookups := []segment.Lookup{{Segment: snapAlpha, ID: "a"}}

				require.NoError(t, prov.Contains(context.Background(), lookups))
				assert.Equal(t, tt.wantState, lookups[0].State)
			})
		})
	}
}

func TestAMalformedPageIsAnErrorNeverTheEndOfTheScan(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		raw     string
		wantMsg string
	}{
		{name: "an empty cursor", raw: "*2\r\n$0\r\n\r\n*1\r\n$1\r\na\r\n", wantMsg: notNumber},
		{name: "a cursor that is not a number", raw: "*2\r\n$2\r\nx1\r\n*0\r\n", wantMsg: notNumber},
		{name: "a negative cursor", raw: "*2\r\n$2\r\n-1\r\n*0\r\n", wantMsg: notNumber},
		{name: "a cursor that is not a string", raw: "*2\r\n:0\r\n*0\r\n", wantMsg: notList},
		{name: "members that are not a list", raw: "*2\r\n$1\r\n0\r\n$1\r\na\r\n", wantMsg: notList},
		{name: "a member that is not a string", raw: "*2\r\n$1\r\n0\r\n*2\r\n$1\r\na\r\n:7\r\n", wantMsg: notList},
		{name: "a reply of the wrong length", raw: "*1\r\n$1\r\n0\r\n", wantMsg: notList},
		{name: "a reply that is not a list", raw: notAList, wantMsg: "reading the scan reply: "},
		{
			name:    "a cursor that comes back",
			raw:     "*2\r\n$1\r\n5\r\n*1\r\n$1\r\na\r\n",
			wantMsg: "returned the cursor that it was sent",
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				srv, prov := snapServer(t, "")
				srv.answerOnly(nameSScan, tt.raw)

				streamErr := firstError(prov.Members(context.Background(), snapAlpha))

				require.ErrorIs(t, streamErr, valkeysegment.ErrProtocol)
				require.ErrorContains(t, streamErr, tt.wantMsg)
				assert.Equal(t, "protocol", prov.Health().Failure, "the health of the provider says so")
			})
		})
	}
}

func TestAMalformedPageKeepsTheLastKnownGood(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		srv, prov := snapServer(t, "")
		srv.seed(snapAlpha, []string{"a", "b"})

		holder, err := snapshot.New(snapAlpha, prov, snapshot.Options{Missing: "", MaxMembers: 0, MaxBytes: 0})
		require.NoError(t, err)
		require.NoError(t, holder.Refresh(context.Background()))

		srv.seed(snapAlpha, []string{"c"}) // the version moved
		srv.answerOnly(nameSScan, "*2\r\n$0\r\n\r\n*0\r\n")

		require.ErrorIs(t, holder.Refresh(context.Background()), valkeysegment.ErrProtocol)
		assert.Equal(t, snapshot.ClassSet, holder.Status().LastError)
		assert.Equal(t, segment.Member, holder.Lookup("a"), "the old set survives")
		assert.Equal(t, segment.NotMember, holder.Lookup("c"))
	})
}

func TestAStoredAbsentIsNotTheAbsentToken(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		srv, prov := snapServer(t, "")
		ctx := context.Background()

		missing, err := prov.Version(ctx, snapAlpha)
		require.NoError(t, err)
		assert.Equal(t, segment.AbsentVersion, missing)

		srv.mu.Lock()
		srv.values[snapVerKey] = "absent"
		srv.mu.Unlock()

		stored, err := prov.Version(ctx, snapAlpha)
		require.NoError(t, err)
		assert.NotEqual(t, segment.AbsentVersion, stored, "the writer stored the very word")

		// the holder follows: the set exists under a missing version key, then the writer stores "absent" and replaces it
		srv.setMembers(snapSetKey, "a")

		srv.mu.Lock()
		delete(srv.values, snapVerKey)
		srv.mu.Unlock()

		holder, err := snapshot.New(snapAlpha, prov, snapshot.Options{Missing: "", MaxMembers: 0, MaxBytes: 0})
		require.NoError(t, err)
		require.NoError(t, holder.Refresh(ctx))
		assert.Equal(t, segment.Member, holder.Lookup("a"))

		srv.setMembers(snapSetKey, "b")

		srv.mu.Lock()
		srv.values[snapVerKey] = "absent"
		srv.mu.Unlock()

		require.NoError(t, holder.Refresh(ctx))
		assert.Equal(t, segment.Member, holder.Lookup("b"), "the version moved: the set is pulled again")
	})
}

func TestSnapshotCallsFeedTheHealthOfTheProvider(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name       string
		onlyGet    string
		wantFail   string
		wantReady  bool
		cancelCall bool
	}{
		{name: "a call that works", wantReady: true},
		{name: "a server error", onlyGet: "-ERR boom\r\n", wantFail: "server"},
		{name: "an ended context is no failure of the store", cancelCall: true},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				srv, prov := snapServer(t, "")
				if tt.onlyGet != "" {
					srv.answerOnly(nameGet, tt.onlyGet)
				}

				ctx := context.Background()

				if tt.cancelCall {
					var cancel context.CancelFunc

					ctx, cancel = context.WithCancel(ctx)
					cancel()
				}

				_, err := prov.Version(ctx, snapAlpha)
				testhelpers.LogError(t, err)

				health := prov.Health()
				assert.Equal(t, tt.wantFail, health.Failure)
				assert.Equal(t, tt.wantReady, health.Ready)
			})
		})
	}
}

func TestInitProbesTheCommandsOfTheSnapshotMode(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name        string
		refuse      string
		wantErrText string
		wantScans   int
		wantGets    int
		snapshot    bool
	}{
		{name: "lookup only: nothing extra", snapshot: false},
		{name: "snapshot", snapshot: true, wantScans: 1, wantGets: 1},
		{name: "SSCAN refused", snapshot: true, refuse: nameSScan, wantErrText: "the command SSCAN is not available"},
		{name: "GET refused", snapshot: true, refuse: nameGet, wantErrText: "the command GET is not available"},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				srv := newInMemoryStubServer(t)
				segs := map[string]valkeysegment.SegmentOptions{
					snapAlpha: {Key: snapSetKey, VersionKey: snapVerKey, Snapshot: tt.snapshot},
				}

				prov, err := valkeysegment.Dial(
					srv.clientOption(),
					&valkeysegment.Options{
						Segments: segs,
						Observer: nil,
						Atomic:   nil,
						Logger:   nil,
						Tracing: tracing.Providers{
							TracerProvider: nil,
							MeterProvider:  nil,
							Propagator:     nil,
						},
						Now:              nil,
						Reconnects:       nil,
						KeyPrefix:        "",
						MissingKey:       "",
						Pipelining:       "",
						MaxIDBytes:       0,
						Timeout:          0,
						BlockingPipeline: 0,
						ConnWriteTimeout: 0,
						ConnectTimeout:   0,
						Retry:            false,
					},
				)
				require.NoError(t, err)

				t.Cleanup(func() {
					ctx, cancel := context.WithTimeout(context.Background(), shutdownBound)
					defer cancel()

					require.NoError(t, prov.Shutdown(ctx))
				})

				if tt.refuse != "" {
					srv.refuse(tt.refuse)
				}

				err = prov.Init(context.Background())

				if tt.wantErrText != "" {
					require.ErrorIs(t, err, valkeysegment.ErrInit)
					require.ErrorIs(t, err, valkeysegment.ErrServer)
					require.ErrorContains(t, err, tt.wantErrText)

					return
				}

				require.NoError(t, err)
				assert.Equal(t, tt.wantScans, srv.count("sscan"))
				assert.Equal(t, tt.wantGets, srv.count("get"))
			})
		})
	}
}

func TestSnapshotProbesAreDeduplicatedAndCountedInTheCap(t *testing.T) {
	t.Parallel()

	shared := valkeysegment.SegmentOptions{Key: snapSetKey, VersionKey: snapVerKey, Snapshot: true}

	distinct := func(n int) map[string]valkeysegment.SegmentOptions {
		segs := map[string]valkeysegment.SegmentOptions{}

		for i := range n {
			name := "s" + strconv.Itoa(100+i)
			segs[name] = valkeysegment.SegmentOptions{
				Key: name + ":{x}", VersionKey: "v:" + name, Snapshot: true, // each in its own namespace
			}
		}

		return segs
	}

	tests := []struct {
		segs        map[string]valkeysegment.SegmentOptions
		name        string
		wantScans   int
		wantGets    int
		wantLookups int
	}{
		{
			name: "three segments that share a set and a version key", wantScans: 1, wantGets: 1, wantLookups: 1,
			segs: map[string]valkeysegment.SegmentOptions{"a": shared, "b": shared, "c": shared},
		},
		{name: "two distinct segments", segs: distinct(2), wantScans: 2, wantGets: 2, wantLookups: 2},
		{
			// the snapshot probes come first: 10 segments make 20 probes, the cap of 16 keeps one for the lookups
			name: "the snapshot probes take the cap before the lookup probes", segs: distinct(10),
			wantScans: 8, wantGets: 7, wantLookups: 1,
		},
		{name: "the cap holds for 20 segments", segs: distinct(20), wantScans: 8, wantGets: 7, wantLookups: 1},
		{
			// 16 lookup namespaces and one snapshot segment: its two probes run, the lookups give way to 14
			name: "16 lookup namespaces and a snapshot segment", segs: lookupAndSnapshot(), wantScans: 1, wantGets: 1,
			wantLookups: 14,
		},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				srv := newInMemoryStubServer(t)

				prov, err := valkeysegment.Dial(
					srv.clientOption(),
					&valkeysegment.Options{
						Segments: tt.segs,
						Atomic:   new(false),
						Observer: nil,
						Logger:   nil,
						Tracing: tracing.Providers{
							TracerProvider: nil,
							MeterProvider:  nil,
							Propagator:     nil,
						},
						Now:              nil,
						Reconnects:       nil,
						KeyPrefix:        "",
						MissingKey:       "",
						Pipelining:       "",
						MaxIDBytes:       0,
						Timeout:          0,
						BlockingPipeline: 0,
						ConnWriteTimeout: 0,
						ConnectTimeout:   0,
						Retry:            false,
					},
				)
				require.NoError(t, err)

				t.Cleanup(func() {
					ctx, cancel := context.WithTimeout(context.Background(), shutdownBound)
					defer cancel()

					require.NoError(t, prov.Shutdown(ctx))
				})

				require.NoError(t, prov.Init(context.Background()))
				assert.Equal(t, tt.wantScans, srv.count("sscan"), "SSCAN probes")
				assert.Equal(t, tt.wantGets, srv.count("get"), "GET probes")
				assert.Equal(t, tt.wantLookups, srv.count("smismember"), "lookup probes")
			})
		})
	}
}

// A read in flight when Shutdown gives up is ended by Shutdown, not by its answer: the gate of the server stays closed
// until the read has returned, so the only way out for the read is the cancellation. (With the gate open, the answer
// can reach the read before it sees the cancellation, and the read then returns its answer: that is not a failure.)
func TestShutdownEndsASnapshotReadInFlight(t *testing.T) {
	t.Parallel()
	synctest.Test(t, func(t *testing.T) {
		srv, prov := snapServer(t, "")
		entered := srv.Hang()

		t.Cleanup(srv.Release) // a failed test must not leave the read at the gate

		ended := make(chan error, 1)

		go func() {
			_, err := prov.Version(context.Background(), snapAlpha)
			ended <- err
		}()

		<-entered // the command is at the server: the read is in flight

		expired, cancel := context.WithCancel(context.Background())
		cancel()
		require.ErrorIs(
			t,
			prov.Shutdown(expired),
			context.Canceled,
			"the read in flight is waited for, bounded by the context",
		)

		select {
		case err := <-ended:
			require.Error(t, err, "the answer is still held by the server: the read ended by the cancellation")
			assert.True(t, errors.Is(err, context.Canceled) || errors.Is(err, valkey.ErrClosing),
				"Shutdown ended the read with its cancellation or the closing of the client")
		case <-time.After(shutdownBound):
			require.FailNow(t, "Shutdown did not end the read in flight")
		}
	})
}

// lookupAndSnapshot is 16 segments of the lookup mode, each in its own namespace, and one segment of the snapshot mode.
func lookupAndSnapshot() map[string]valkeysegment.SegmentOptions {
	segs := map[string]valkeysegment.SegmentOptions{
		"zsnap": {Key: "zsnap:{x}", VersionKey: "v:zsnap", Snapshot: true},
	}

	for i := range 16 {
		name := "l" + strconv.Itoa(100+i)
		segs[name] = valkeysegment.SegmentOptions{Key: name + ":{x}"}
	}

	return segs
}

// A key that holds another kind of value is the answer of the store about this set: its class is the one of the set. An
// error of the store that is not about the set (a store that loads) stays a read failure.
func TestASnapshotErrorIsTheClassOfTheSetOnlyForAWrongType(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name      string
		reply     string
		wantClass snapshot.Class
	}{
		{
			name:      "wrong type",
			reply:     replyWrongType,
			wantClass: snapshot.ClassSet,
		},
		{name: "loading", reply: "-LOADING Valkey is loading the dataset in memory\r\n", wantClass: snapshot.ClassRead},
	}

	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()
			synctest.Test(t, func(t *testing.T) {
				srv, prov := snapServer(t, "")
				srv.seed(snapAlpha, []string{"a"})
				srv.answerOnly(nameSScan, tt.reply)

				holder, err := snapshot.New(snapAlpha, prov, snapshot.Options{Missing: "", MaxMembers: 0, MaxBytes: 0})
				require.NoError(t, err)

				require.Error(t, holder.Refresh(context.Background()))
				assert.Equal(t, tt.wantClass, holder.Status().LastError)
			})
		})
	}
}

func TestStore(t *testing.T) {
	t.Parallel()

	store := valkeysegment.Capabilities()

	assert.True(t, store.Serves())
	assert.True(t, segment.SupportsMode(&store, segment.ModeLookup))
	assert.True(t, segment.SupportsMode(&store, segment.ModeSnapshot))
	assert.NoError(t, segment.RequireVersioner("alpha", "valkey", &store))
}
