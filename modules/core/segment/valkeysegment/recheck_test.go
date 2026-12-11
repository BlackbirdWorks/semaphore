package valkeysegment_test

import (
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/modules/core/segment"
	"github.com/blackbirdworks/semaphore/modules/core/segment/valkeysegment"
	"github.com/blackbirdworks/semaphore/modules/core/testhelpers/clocktest"
)

const (
	replyNoPermHMGet = "-NOPERM this user has no permissions to run the 'hmget' command\r\n"
	replyNoPermMulti = "-NOPERM this user has no permissions to run the 'multi' command\r\n"
	replyLoading     = "-LOADING Valkey is loading the dataset in memory\r\n"
	lineWarnHMGet    = "+hmget"
	lineBackHMGet    = "may run HMGET again"
	lineWarnMulti    = "+multi +exec"
	lineBackMulti    = "may run MULTI and EXEC again"
	allow            = "allow"
	sec              = time.Second
)

// stepClock is a clock that a test moves by hand.
type stepClock struct {
	now time.Time
	mu  sync.Mutex
}

func (c *stepClock) Now() time.Time {
	c.mu.Lock()
	defer c.mu.Unlock()

	return c.now
}

func (c *stepClock) at(since time.Duration) {
	c.mu.Lock()
	defer c.mu.Unlock()

	c.now = clocktest.Instant().Add(since)
}

// retryStep is one call at a moment: what the server answers from now on (reply: allow lets the command through, ""
// leaves the answer as it was), the commands that reached the server in all since Init, and the state afterwards.
type retryStep struct {
	reply         string
	at            time.Duration
	wantCommands  int
	wantRefused   bool
	wantRecovered int
}

// metaSchedule: Init finds the denial at time 0, the first try is due after one minute and the wait doubles to the cap
// of 15 minutes (3 tries refused, one that is answered LOADING, then the wait of 15 minutes twice), and the user is
// granted the permission before the try at 3600 s.
func metaSchedule() []retryStep {
	return []retryStep{
		{at: 59 * sec, wantCommands: 1, wantRefused: true},
		{at: 60 * sec, wantCommands: 2, wantRefused: true},
		{at: 179 * sec, wantCommands: 2, wantRefused: true},
		{at: 180 * sec, wantCommands: 3, wantRefused: true},
		{at: 419 * sec, wantCommands: 3, wantRefused: true},
		{at: 420 * sec, reply: replyLoading, wantCommands: 4, wantRefused: true},
		{at: 899 * sec, wantCommands: 4, wantRefused: true},
		{at: 900 * sec, reply: replyNoPermHMGet, wantCommands: 5, wantRefused: true},
		{at: 1799 * sec, wantCommands: 5, wantRefused: true},
		{at: 1800 * sec, wantCommands: 6, wantRefused: true},
		{at: 2699 * sec, wantCommands: 6, wantRefused: true},
		{at: 2700 * sec, wantCommands: 7, wantRefused: true},
		{at: 3599 * sec, reply: allow, wantCommands: 7, wantRefused: true},
		{at: 3600 * sec, wantCommands: 8, wantRecovered: 1},
		{at: 3601 * sec, wantCommands: 9, wantRecovered: 1},
	}
}

func arrangeReply(srv *stubServer, command, denied, reply string) {
	switch reply {
	case "":
	case allow:
		srv.refuse("")
	default:
		srv.refuseWith(command, reply)
	}

	_ = denied
}

func TestProvider_MetadataRecoversFromANoPerm(t *testing.T) {
	t.Parallel()

	srv := newStubServer(t)
	srv.refuseWith(nameHMGet, replyNoPermHMGet)
	writeMeta(srv, snapAlpha, 3)

	clk := &stepClock{}
	clk.at(0)

	prov := metaProviderOn(t, srv, clk.Now, snapAlpha)
	ctx, logs := loggedContext(t)

	require.NoError(t, prov.Init(ctx))
	require.True(t, prov.Status().MetadataDenied, "Init found the denial")

	for _, step := range metaSchedule() {
		clk.at(step.at)
		arrangeReply(srv, nameHMGet, replyNoPermHMGet, step.reply)

		require.NoError(t, prov.RefreshMeta(ctx), "at %s", step.at)

		assert.Equal(t, step.wantCommands, srv.count("hmget"), "HMGETs at %s", step.at)
		assert.Equal(t, step.wantRefused, prov.Status().MetadataDenied, "state at %s", step.at)
		assert.Equal(t, step.wantRecovered, strings.Count(logs.String(), lineBackHMGet), "INFO at %s", step.at)
		assert.Equal(t, 1, strings.Count(logs.String(), lineWarnHMGet), "one WARN, never more, at %s", step.at)
	}

	version, err := prov.Version(ctx, snapAlpha)
	require.NoError(t, err, "the metadata is followed again")
	assert.NotEmpty(t, version)

	_, found := prov.MetaOf(snapAlpha)
	assert.True(t, found)
}

func TestProvider_TransactionRecoversFromANoPerm(t *testing.T) {
	t.Parallel()

	srv := loaded(t)
	srv.refuseWith(cmdMULTI, replyNoPermMulti)

	clk := &stepClock{}
	clk.at(0)

	opts := atomicOptions(nil)
	opts.Now = clk.Now

	prov := newProvider(t, srv, opts)
	ctx, logs := loggedContext(t)

	require.NoError(t, prov.Init(ctx))
	require.False(t, prov.Status().Transaction, "Init found the denial")

	base := srv.count("multi")
	lookups := []segment.Lookup{lk(segBeta, idAlice)}

	steps := []retryStep{
		{at: 59 * sec, wantCommands: 0},
		{at: 60 * sec, wantCommands: 1},
		{at: 179 * sec, wantCommands: 1},
		{at: 180 * sec, wantCommands: 2},
		{at: 419 * sec, reply: allow, wantCommands: 2},
		{at: 420 * sec, wantCommands: 4, wantRecovered: 1},
	}

	for _, step := range steps {
		clk.at(step.at)
		arrangeReply(srv, cmdMULTI, replyNoPermMulti, step.reply)

		require.NoError(t, prov.Contains(ctx, lookups), "at %s", step.at)
		assert.Equal(t, []segment.State{segment.Member}, states(lookups), "the answer at %s", step.at)

		assert.Equal(t, step.wantCommands, srv.count("multi")-base, "MULTIs at %s", step.at)
		assert.Equal(t, step.wantRecovered == 1, prov.Status().Transaction, "state at %s", step.at)
		assert.Equal(t, step.wantRecovered, strings.Count(logs.String(), lineBackMulti), "INFO at %s", step.at)
		assert.Equal(t, 1, strings.Count(logs.String(), lineWarnMulti), "one WARN, never more, at %s", step.at)
	}
}

func metaProviderOn(
	tb testing.TB, srv *stubServer, now func() time.Time, names ...string,
) *valkeysegment.Provider {
	tb.Helper()

	segs := map[string]valkeysegment.SegmentOptions{}
	for _, name := range names {
		segs[name] = valkeysegment.SegmentOptions{Key: "seg:{" + name + "}", MetaVersion: true, Snapshot: true}
	}

	return newProvider(tb, srv, &valkeysegment.Options{
		Segments: segs, KeyPrefix: metaPrefix, Timeout: callTimeout, Now: now,
	})
}
