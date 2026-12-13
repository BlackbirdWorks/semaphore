package keysynctest

import (
	"context"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/deltaset"
	"github.com/blackbirdworks/semaphore/internal/relay/flagsource/objectstore/storekit/keysync"
)

// The lines of the logs that the scenarios look for, the replies of a refusing server and the values of the flags.
const (
	replyNoPermZCard = "-NOPERM this user has no permissions to run the 'zcard' command\r\n"
	logNoSet         = "has no sorted set"
	logNoMember      = "have no member"
	logNoKey         = "sorted set and the keys differ"
	logRefused       = "refuses the commands"
	logWrongType     = "holds a value that is no sorted set"
	levelError       = "ERROR"
	levelWarn        = "WARN"
	// backstop is the interval of the full read that the stores use when the config gives none.
	backstop = 10 * time.Minute
	// refusedPasses is the number of passes that the refusal scenario runs.
	refusedPasses = 5
	// fullReadProbes is the number of probes of a full read: before the keys and after them.
	fullReadProbes = 2
	logWorks       = "the sorted set works"
	logNotJSON     = "are not read"
	logJSONAgain   = "JSON again"
	keyA           = Prefix + "a"
	keyB           = Prefix + "b"
	keyC           = Prefix + "c"
	valA           = `{"v":1}`
	valB           = `{"v":2}`
	valC           = `{"v":3}`
	valA2          = `{"v":11}`
	bodyAB         = `{"a":{"v":1},"b":{"v":2}}`
	bodyA          = `{"a":{"v":1}}`
	bodyA2B        = `{"a":{"v":11},"b":{"v":2}}`
	// memberAt is the update time of the members of the first scenarios, serverAt the time of the server.
	memberAt = 1000
	serverAt = 1_000_000
	// passesWhile is the number of passes that the crash scenarios count full reads over.
	passesWhile = 2
	// listedKeys is how many of the 5 keys of the drift scan scenario the set lists; secondScan and threeHoursScans are
	// the SCAN passes after the first hour and after the third hour (one at the start, one each hour).
	listedKeys      = 3
	secondScan      = 2
	threeHoursScans = 4
	// tinyLimit is a size limit that no flag file fits.
	tinyLimit = 3
	// now is the time of the server in the crash scenarios, old the update time of the flags held before them: past
	// the overlap, so that a delta does not read them again by itself.
	now = int64(100_000_000)
	old = now - int64(10*time.Minute/time.Millisecond)
)

// seeded is an env with the flags a and b written the way a writer does, and read once in full and once as a delta.
func seeded(t *testing.T, factory Factory) (*Env, string) {
	t.Helper()

	env := NewEnv(t, factory)
	set := keysync.SetKey(Prefix)

	env.Stub.Put(keyA, valA)
	env.Stub.Put(keyB, valB)
	env.Stub.PutMember(set, keyA, old)
	env.Stub.PutMember(set, keyB, old)
	env.Stub.SetTime(now)

	body, etag := env.Get(t.Context(), "")
	require.JSONEq(t, bodyAB, body)

	body, _ = env.Get(t.Context(), etag)
	require.Empty(t, body, "the delta of an idle set is not modified")

	return env, etag
}

// RunScenarios runs the scenarios of the sorted set of a prefix, one subtest each.
func RunScenarios(t *testing.T, factory Factory) {
	t.Helper()

	scenarios := []struct {
		run  func(t *testing.T, factory Factory)
		name string
	}{
		{scenarioNoSet, "no set"},
		{scenarioRefused, "commands refused"},
		{scenarioWrongType, "the key of the set holds a string"},
		{scenarioWarmRefused, "a warm store whose ACL starts to refuse the probe"},
		{scenarioWarmRefusedInExec, "a warm store whose ACL refuses a command of the probe at EXEC"},
		{scenarioWarmWrongType, "a warm store whose key of the set becomes a string"},
		{scenarioRace, "a writer between the probe and the keys"},
		{scenarioBackstop, "a key gone with its member left is healed at the backstop"},
		{scenarioBound, "a member at the score of the bound"},
		{scenarioFailures, "failures"},
		{scenarioProbe, "the probe is one transaction"},
		{scenarioRetain, "retain"},
		{scenarioUnreadable, "a value that is no JSON"},
		{scenarioDriftKeyWithoutMember, "drift: key without member"},
		{scenarioDriftScan, "the drift scan: unlisted keys, once an hour"},
		{scenarioDriftMemberWithoutKey, "drift: member without key"},
		{scenarioWriteCrash, "crash of a writer between its two commands"},
		{scenarioRetainDuringPass, "a file dropped while a pass of it runs"},
		{scenarioSetRemovedWhileSpaced, "the set and its flags are removed while full reads are spaced out"},
	}

	for _, sc := range scenarios {
		t.Run(sc.name, func(t *testing.T) {
			t.Parallel()

			sc.run(t, factory)
		})
	}
}

func scenarioNoSet(t *testing.T, factory Factory) {
	t.Helper()

	env := NewEnv(t, factory)
	ctx, out := Logged(t)

	env.Stub.Put(keyA, valA)

	body, etag := env.Get(ctx, "")
	assert.JSONEq(t, bodyA, body)
	assert.Equal(
		t,
		storekit.ValueHash([]byte(body)),
		etag,
		"the ETag is the hash of the file, as before the sorted set",
	)

	env.Get(ctx, etag)
	env.Get(ctx, etag)

	stats, _ := env.Stats()
	assert.True(t, stats.Unavailable, "the mode is shown: every pass reads the whole file")
	assert.Equal(t, passesWhile+1, stats.Full)
	assert.Equal(t, 0, stats.Delta)
	assert.Equal(t, passesWhile+1, Commands(env.Stub, "scan"), "a scan at every pass, as before")
	assert.Equal(t, 1, out.Count(logNoSet), "one line for the state, not one for each pass")
	assert.Zero(t, out.Count(logNoMember), "a deployment with no set did nothing wrong: no warning about members")
	assert.NotContains(t, out.Text(), levelWarn)

	// the writer starts to keep the set: the next pass reads in full and finds it, the one after reads a delta
	env.Stub.PutMember(keysync.SetKey(Prefix), keyA, memberAt)
	env.Stub.SetTime(serverAt)
	env.Get(ctx, etag)
	env.Get(ctx, etag)

	stats, _ = env.Stats()
	assert.False(t, stats.Unavailable)
	assert.Equal(t, 1, stats.Delta)
	assert.Equal(t, 1, out.Count(logWorks))
	assert.Equal(t, 1, out.Count(logNoSet))
}

func scenarioRefused(t *testing.T, factory Factory) {
	t.Helper()

	env := NewEnv(t, factory)
	ctx, out := Logged(t)

	env.Stub.Put(keyA, valA)
	env.Stub.PutMember(keysync.SetKey(Prefix), keyA, memberAt)
	env.Stub.FailCommand("ZCARD", replyNoPermZCard)

	for range refusedPasses {
		body, _ := env.Get(ctx, "")
		assert.JSONEq(t, bodyA, body, "the keys are read whatever the sorted set")
	}

	stats, _ := env.Stats()
	assert.True(t, stats.Unavailable)
	assert.Equal(t, 1, out.Count(logRefused))
	assert.Contains(t, out.Text(), levelError)
	assert.Equal(t, 1, Commands(env.Stub, "multi"),
		"the refused probe is not sent again at every pass: the access log of the server would fill")

	// the backstop interval is not over: still no probe
	env.Advance(backstop - time.Second)
	env.Get(ctx, "")
	assert.Equal(t, 1, Commands(env.Stub, "multi"))

	// the user may run the commands now; the next probe is at the backstop interval
	env.Stub.FailCommand("ZCARD", "")
	env.Advance(time.Second)
	env.Get(ctx, "")
	assert.Equal(t, 1+fullReadProbes, Commands(env.Stub, "multi"), "asked again once the interval is over")

	env.Get(ctx, "")

	stats, _ = env.Stats()
	assert.False(t, stats.Unavailable)
	assert.Positive(t, stats.Delta)
	assert.Equal(t, 1, out.Count(logWorks))
	assert.Equal(t, 1, out.Count(logRefused))
}

// scenarioWrongType: a string where the set belongs (an old flag called ":updated"): the file is read by keys at every
// pass as before the set, the string is no flag, one ERROR says why, one INFO when it is fixed.
func scenarioWrongType(t *testing.T, factory Factory) {
	t.Helper()

	env := NewEnv(t, factory)
	ctx, out := Logged(t)
	set := keysync.SetKey(Prefix)

	env.Stub.Put(keyA, valA)
	env.Stub.Put(set, valB)

	for range refusedPasses {
		body, _ := env.Get(ctx, "")
		assert.JSONEq(t, bodyA, body, "a cold start serves the flags; the string at the key of the set is no flag")
	}

	stats, _ := env.Stats()
	assert.True(t, stats.Unavailable)
	assert.Equal(t, refusedPasses, Commands(env.Stub, "scan"), "a scan at every pass, as before the set")
	assert.Equal(t, 1, out.Count(logWrongType), "one line for the state")
	assert.Contains(t, out.Text(), levelError)
	assert.NotContains(t, out.Text(), levelWarn)
	assert.NotContains(t, out.Text(), valB)

	env.Stub.Delete(set)
	env.Stub.PutMember(set, keyA, memberAt)
	env.Stub.SetTime(serverAt)
	env.Get(ctx, "")
	env.Get(ctx, "")

	stats, _ = env.Stats()
	assert.False(t, stats.Unavailable)
	assert.Equal(t, 1, out.Count(logWorks))
}

// scenarioWarmRefused: deltas work, then the ACL starts to refuse the probe. In that pass the refused probe is sent
// once (the pass falls back to the full read without asking again) and the flags are served.
func scenarioWarmRefused(t *testing.T, factory Factory) {
	t.Helper()

	env, _ := seeded(t, factory)
	ctx, out := Logged(t)

	before := Commands(env.Stub, "multi")

	env.Stub.FailCommand("ZCARD", replyNoPermZCard)

	body, _ := env.Get(ctx, "")
	assert.JSONEq(t, bodyAB, body, "the keys are read whatever the sorted set")
	assert.Equal(t, before+1, Commands(env.Stub, "multi"), "the refused probe is sent once in the pass, not twice")
	assert.Equal(t, 1, out.Count(logRefused))

	env.Get(ctx, "")
	assert.Equal(t, before+1, Commands(env.Stub, "multi"), "and not again before the interval is over")
}

// scenarioWarmRefusedInExec: the refusal is not at queue time but in the array that EXEC answers (the ACL changed
// between the two, or a command is refused only when it runs): it is the refusal of the commands, never a failed pass.
func scenarioWarmRefusedInExec(t *testing.T, factory Factory) {
	t.Helper()

	for _, command := range []string{"ZCARD", "ZRANGEBYSCORE", "TIME"} {
		t.Run(command, func(t *testing.T) {
			t.Parallel()

			env, _ := seeded(t, factory)
			ctx, out := Logged(t)

			before := Commands(env.Stub, "multi")

			env.Stub.FailInExec(command, strings.Replace(replyNoPermZCard, "zcard", strings.ToLower(command), 1))

			body, _ := env.Get(ctx, "")
			assert.JSONEq(t, bodyAB, body, "the keys are read whatever the sorted set")
			assert.Equal(t, before+1, Commands(env.Stub, "multi"), "the refused probe is sent once in the pass")
			assert.Equal(t, 1, out.Count(logRefused))
			assert.Contains(t, out.Text(), levelError)

			stats, _ := env.Stats()
			assert.True(t, stats.Unavailable)
		})
	}
}

// scenarioWarmWrongType: deltas work, then the key of the set is replaced by a string: every pass still serves the
// flags (also one written after the replacement), one ERROR says why; a proper set brings the deltas back, one INFO.
func scenarioWarmWrongType(t *testing.T, factory Factory) {
	t.Helper()

	env, etag := seeded(t, factory)
	ctx, out := Logged(t)
	set := keysync.SetKey(Prefix)

	env.Stub.Delete(set)
	env.Stub.Put(set, valB)

	for range refusedPasses {
		body, _ := env.Get(ctx, "")
		assert.JSONEq(t, bodyAB, body, "the flags are served at every pass; the string is no flag")
	}

	env.Stub.Put(keyC, valC)

	body, _ := env.Get(ctx, "")
	assert.JSONEq(t, `{"a":{"v":1},"b":{"v":2},"c":{"v":3}}`, body, "a flag written after the replacement is served")
	assert.Equal(t, 1, out.Count(logWrongType), "one line for the change")
	assert.Contains(t, out.Text(), levelError)
	assert.NotContains(t, out.Text(), valB)

	stats, _ := env.Stats()
	assert.True(t, stats.Unavailable)

	env.Stub.Delete(set)
	env.Stub.PutMember(set, keyA, memberAt)
	env.Stub.PutMember(set, keyB, memberAt)
	env.Stub.PutMember(set, keyC, memberAt)
	env.Stub.SetTime(serverAt)
	env.Get(ctx, etag)
	env.Get(ctx, etag)

	stats, _ = env.Stats()
	assert.False(t, stats.Unavailable)
	assert.Positive(t, stats.Delta)
	assert.Equal(t, 1, out.Count(logWorks))
	assert.Equal(t, 1, out.Count(logWrongType))
}

// scenarioRace: a writer lands between the probe of a full read and the keys it reads. The count of that read is not
// trusted: no offset is recorded, no difference is reported, and the next read is the one that counts.
func scenarioRace(t *testing.T, factory Factory) {
	t.Helper()

	env := NewEnv(t, factory)
	ctx, out := Logged(t)
	set := keysync.SetKey(Prefix)

	env.Stub.Put(keyA, valA)
	env.Stub.Put(keyB, valB)
	env.Stub.PutMember(set, keyA, old)
	env.Stub.PutMember(set, keyB, old)
	env.Stub.SetTime(now)

	env.Stub.Before("STRLEN", func() {
		env.Stub.Before("STRLEN", nil)
		env.Stub.Put(keyC, valC)
		env.Stub.PutMember(set, keyC, now)
	})

	body, etag := env.Get(ctx, "")
	assert.JSONEq(t, bodyAB, body, "the members of the probe are the flags of that read")

	stats, _ := env.Stats()
	assert.False(t, stats.Unreconciled, "a count that a writer moved is no difference of the store")
	assert.Zero(t, stats.Offset)

	env.Get(ctx, etag)
	env.Get(ctx, etag)

	stats, _ = env.Stats()
	assert.Equal(t, passesWhile, stats.Full, "the read after the race takes the count")
	assert.Equal(t, 1, stats.Delta)
	assert.Zero(t, stats.Suppressed)
	assert.False(t, stats.Unreconciled)
	assert.Zero(t, out.Count(logNoKey), "the race is no state of the store: nothing is logged")
	assert.Zero(t, out.Count(logNoMember))
}

// scenarioBackstop: a key that is gone while its member is left (an eviction, an expiry, a manual DEL) is no change
// that a count of members can see: the file heals at the backstop interval of 10 minutes, not before.
func scenarioBackstop(t *testing.T, factory Factory) {
	t.Helper()

	env, etag := seeded(t, factory)

	env.Stub.Delete(keyB)

	body, _ := env.Get(t.Context(), etag)
	assert.Empty(t, body, "the member is still counted: a delta sees nothing")

	env.Advance(backstop - time.Second)

	body, _ = env.Get(t.Context(), etag)
	assert.Empty(t, body, "not before the interval is over")

	env.Advance(time.Second)

	body, _ = env.Get(t.Context(), etag)
	assert.JSONEq(t, bodyA, body, "the full read at the backstop finds the key gone")
}

// scenarioBound: a rewrite whose score is exactly the lower bound of the delta (the held mark less the overlap) is
// read.
func scenarioBound(t *testing.T, factory Factory) {
	t.Helper()

	env := NewEnv(t, factory)
	set := keysync.SetKey(Prefix)

	env.Stub.Put(keyA, valA)
	env.Stub.Put(keyB, valB)
	env.Stub.PutMember(set, keyA, old-int64(3*time.Minute/time.Millisecond))
	env.Stub.PutMember(set, keyB, old)
	env.Stub.SetTime(now)

	_, etag := env.Get(t.Context(), "")
	body, _ := env.Get(t.Context(), etag)
	require.Empty(t, body)

	env.Stub.Put(keyA, valA2)
	env.Stub.PutMember(set, keyA, old-int64(deltaset.DefaultOverlap/time.Millisecond))

	body, _ = env.Get(t.Context(), etag)
	assert.JSONEq(t, bodyA2B, body, "the bound is inclusive")
}

func scenarioFailures(t *testing.T, factory Factory) {
	t.Helper()

	env := NewEnv(t, factory)

	env.Stub.Put(keyA, valA)
	env.Stub.PutMember(keysync.SetKey(Prefix), keyA, memberAt)

	body, _ := env.Get(t.Context(), "")
	require.JSONEq(t, bodyA, body)

	ended, cancel := context.WithCancel(t.Context())
	cancel()

	_, err := env.Store.Get(ended, objectstore.GetRequest{Key: File, Limit: Limit})
	require.Error(t, err, "a pass that ends is a failed pass, never an empty file")

	fetch, ok := fetchOf(err)
	require.True(t, ok)
	assert.True(t, fetch.Retryable)

	_, err = env.Store.Get(t.Context(), objectstore.GetRequest{Key: File, Limit: tinyLimit})
	require.ErrorIs(t, err, objectstore.ErrTooLarge)
}

func scenarioProbe(t *testing.T, factory Factory) {
	t.Helper()

	env := NewEnv(t, factory)

	env.Stub.Put(keyA, valA)
	env.Stub.PutMember(keysync.SetKey(Prefix), keyA, memberAt)

	env.Get(t.Context(), "")

	var got []string

	for _, args := range env.Stub.Commands() {
		switch name := strings.ToLower(args[0]); name {
		case "multi", "zcard", "zrangebyscore", "time", "exec":
			got = append(got, name)
		}
	}

	one := []string{"multi", "zcard", "zrangebyscore", "time", "exec"}
	assert.Equal(t, slices.Concat(one, one), got,
		"the count, the members and the time of the server are one transaction; a full read takes it before the keys "+
			"and after them")
}

func scenarioRetain(t *testing.T, factory Factory) {
	t.Helper()

	env := NewEnv(t, factory)

	env.Stub.Put(keyA, valA)
	env.Stub.PutMember(keysync.SetKey(Prefix), keyA, memberAt)
	env.Get(t.Context(), "")

	_, found := env.Stats()
	require.True(t, found)

	env.Store.Retain([]string{"unrelated.yaml", OtherFile})

	_, found = env.Stats()
	assert.False(t, found, "the state of a file that left the configuration is dropped")

	body, _ := env.Get(t.Context(), "")
	assert.JSONEq(t, bodyA, body, "a file that comes back starts with a full read")
}

// scenarioUnreadable: a value that is no JSON keeps the held definition, one warning with a count, one line when it is
// repaired; and the content of the value is in no log.
func scenarioUnreadable(t *testing.T, factory Factory) {
	t.Helper()

	env, etag := seeded(t, factory)
	ctx, out := Logged(t)

	env.Stub.Put(keyA, "{PLANTED-FLAG-CONTENT")
	env.Stub.PutMember(keysync.SetKey(Prefix), keyA, now)

	body, _ := env.Get(ctx, etag)
	assert.Empty(t, body, "the held definition of the flag stays served")
	assert.Equal(t, 1, out.Count(logNotJSON))

	bad, _ := env.Stats()
	assert.Equal(t, 1, bad.Unreadable, "the stats count the unreadable item, as /info shows it")

	env.Get(ctx, etag)
	assert.Equal(t, 1, out.Count(logNotJSON), "once for the state, not once for each pass")

	env.Stub.Put(keyA, valA2)
	env.Stub.PutMember(keysync.SetKey(Prefix), keyA, now+1)

	body, _ = env.Get(ctx, etag)
	assert.JSONEq(t, bodyA2B, body)
	assert.Equal(t, 1, out.Count(logJSONAgain))
	assert.NotContains(t, out.Text(), "PLANTED")

	stats, _ := env.Stats()
	assert.False(t, stats.Unreconciled, "an unreadable item is not a missing one")
	assert.Zero(t, stats.Unreadable, "a repaired item leaves the count")
}

// scenarioDriftKeyWithoutMember: a key that the set does not list is served (as when every full read was a SCAN), with
// a WARN, once, and every pass is a full read until the writer lists it.
func scenarioDriftKeyWithoutMember(t *testing.T, factory Factory) {
	t.Helper()

	env := NewEnv(t, factory)
	ctx, out := Logged(t)

	env.Stub.Put(keyA, valA)
	env.Stub.PutMember(keysync.SetKey(Prefix), keyA, memberAt)
	env.Stub.SetTime(serverAt)
	env.Stub.Put(keyB, valB)

	body, etag := env.Get(ctx, "")
	assert.JSONEq(t, bodyAB, body)

	env.Get(ctx, etag)
	env.Get(ctx, etag)

	stats, _ := env.Stats()
	assert.Equal(t, 1, stats.WithoutUpdate)
	assert.True(t, stats.Unreconciled)
	assert.Zero(t, stats.Delta, "every pass is a full read")
	assert.Equal(t, 1, out.Count(logNoMember), "once, not at every pass")
	assert.Equal(t, 1, Commands(env.Stub, "SCAN"), "the drift scan ran once: the first read")
}

// scenarioDriftScan: the set lists 3 of 5 keys and all 5 are served at the start; a sixth key that nobody lists is
// served after the next drift scan and not before; an unlisted key that is deleted is gone at the next read; the SCANs
// of 3 simulated hours with a full read every 10 minutes are one for each hour.
func scenarioDriftScan(t *testing.T, factory Factory) {
	t.Helper()

	env := NewEnv(t, factory)
	ctx, out := Logged(t)
	set := keysync.SetKey(Prefix)
	names := []string{"a", "b", "c", "d", "e"}

	for i, name := range names {
		env.Stub.Put(Prefix+name, valA)

		if i < listedKeys {
			env.Stub.PutMember(set, Prefix+name, memberAt)
		}
	}

	env.Stub.SetTime(serverAt)

	body, _ := env.Get(ctx, "")
	assert.JSONEq(t, `{"a":{"v":1},"b":{"v":1},"c":{"v":1},"d":{"v":1},"e":{"v":1}}`, body, "5 of 5 at the start")
	assert.Equal(t, 1, out.Count(logNoMember))
	assert.Equal(t, 1, Commands(env.Stub, "SCAN"))

	env.Stub.Put(Prefix+"f", valA)
	env.Stub.Delete(Prefix + "e")

	env.Advance(backstop)

	body, _ = env.Get(ctx, "")
	assert.JSONEq(t, `{"a":{"v":1},"b":{"v":1},"c":{"v":1},"d":{"v":1}}`, body,
		"the deleted unlisted key is gone at the next read; the sixth is not seen before the next drift scan")
	assert.Equal(t, 1, Commands(env.Stub, "SCAN"), "no scan between two drift scans")

	for range 5 {
		env.Advance(backstop)
		env.Get(ctx, "")
	}

	assert.Equal(t, secondScan, Commands(env.Stub, "SCAN"), "the scan is due an hour after the first")

	body, _ = env.Get(ctx, "")
	assert.JSONEq(t, `{"a":{"v":1},"b":{"v":1},"c":{"v":1},"d":{"v":1},"f":{"v":1}}`, body, "sixth key after the scan")

	for range 6 * 2 {
		env.Advance(backstop)
		env.Get(ctx, "")
	}

	assert.Equal(t, threeHoursScans, Commands(env.Stub, "SCAN"), "3 simulated hours plus the start: 1 pass each hour")
}

func scenarioDriftMemberWithoutKey(t *testing.T, factory Factory) {
	t.Helper()

	env := NewEnv(t, factory)
	ctx, out := Logged(t)

	env.Stub.Put(keyA, valA)
	env.Stub.PutMember(keysync.SetKey(Prefix), keyA, memberAt)
	env.Stub.SetTime(serverAt)
	env.Stub.PutMember(keysync.SetKey(Prefix), keyB, memberAt)

	body, etag := env.Get(ctx, "")
	assert.JSONEq(t, bodyA, body)

	env.Get(ctx, etag)
	env.Get(ctx, etag)

	stats, _ := env.Stats()
	assert.Zero(t, stats.WithoutUpdate)
	assert.True(t, stats.Unreconciled)
	assert.Positive(t, stats.Delta, "deltas go on with a constant offset")
	assert.Equal(t, 1, out.Count(logNoKey), "once, not at every pass")
}

// crashCase is a state a writer leaves, and what the store does about it.
type crashCase struct {
	arrange func(env *Env)
	// finish is the command the writer would have sent next.
	finish         func(env *Env)
	name           string
	wantBody       string
	wantAfterBody  string
	wantFullGrowth bool
	wantStale      bool
}

// crashCases are the states of a writer that stops between its two commands, in both orders.
func crashCases() []crashCase {
	set := keysync.SetKey(Prefix)

	return []crashCase{
		{
			name: "write, safe order: ZADD done, SET not (new flag): not served, heals when SET comes",
			arrange: func(env *Env) {
				env.Stub.PutMember(set, keyC, now)
			},
			finish:        func(env *Env) { env.Stub.Put(keyC, valC) },
			wantBody:      "",
			wantAfterBody: `{"a":{"v":1},"b":{"v":2},"c":{"v":3}}`,
		},
		{
			name: "write, safe order: ZADD done, SET not (rewrite): the old value stays, SET soon after is seen",
			arrange: func(env *Env) {
				env.Stub.PutMember(set, keyA, now)
			},
			finish:        func(env *Env) { env.Stub.Put(keyA, valA2) },
			wantBody:      "",
			wantAfterBody: bodyA2B,
		},
		{
			name: "write, safe order: SET after more than the overlap is seen at the backstop only",
			arrange: func(env *Env) {
				env.Stub.PutMember(set, keyA, now)
				env.Get(env.t.Context(), "")
				env.Stub.SetTime(now + int64(10*time.Minute/time.Millisecond))
			},
			finish:        func(env *Env) { env.Stub.Put(keyA, valA2) },
			wantBody:      "",
			wantAfterBody: bodyA2B,
			wantStale:     true,
		},
		{
			name: "write, other order: SET done, ZADD not (rewrite): stale until the backstop",
			arrange: func(env *Env) {
				env.Stub.Put(keyA, valA2)
			},
			finish:        func(*Env) {},
			wantBody:      "",
			wantAfterBody: bodyA2B,
			wantStale:     true,
		},
		{
			name: "write, other order: SET done, ZADD not (new flag): not a flag until the ZADD comes",
			arrange: func(env *Env) {
				env.Stub.Put(keyC, valC)
			},
			finish:        func(env *Env) { env.Stub.PutMember(set, keyC, now) },
			wantBody:      "",
			wantAfterBody: `{"a":{"v":1},"b":{"v":2},"c":{"v":3}}`,
		},
		{
			name: "delete, safe order: ZREM done, DEL not: the flag is gone at once",
			arrange: func(env *Env) {
				env.Stub.DropMember(set, keyB)
			},
			finish:        func(env *Env) { env.Stub.Delete(keyB) },
			wantBody:      bodyA,
			wantAfterBody: "",
		},
		{
			name: "delete, other order: DEL done, ZREM not: the flag stays served until ZREM comes",
			arrange: func(env *Env) {
				env.Stub.Delete(keyB)
			},
			finish:        func(env *Env) { env.Stub.DropMember(set, keyB) },
			wantBody:      "",
			wantAfterBody: bodyA,
		},
		{
			name: "delete, other order: DEL done, ZREM never comes: the flag is gone at the backstop",
			arrange: func(env *Env) {
				env.Stub.Delete(keyB)
			},
			finish:        func(*Env) {},
			wantBody:      "",
			wantAfterBody: bodyA,
			wantStale:     true,
		},
	}
}

// scenarioWriteCrash runs each state a writer without a script leaves when it stops between its two commands: the order
// the package documents (the member first, the key second) against the other one.
func scenarioWriteCrash(t *testing.T, factory Factory) {
	t.Helper()

	for _, tt := range crashCases() {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			env, etag := seeded(t, factory)

			tt.arrange(env)

			body, etag2 := env.Get(t.Context(), etag)
			assert.Equal(
				t,
				strings.ReplaceAll(tt.wantBody, " ", ""),
				strings.ReplaceAll(body, " ", ""),
				"after the crash",
			)

			if body != "" {
				etag = etag2
			}

			before, _ := env.Stats()

			env.Get(t.Context(), etag)
			env.Get(t.Context(), etag)

			after, _ := env.Stats()
			assert.Equal(
				t,
				tt.wantFullGrowth,
				after.Full-before.Full == passesWhile,
				"a full read at every pass while it lasts",
			)

			tt.finish(env)

			body, _ = env.Get(t.Context(), etag)

			if tt.wantStale {
				assert.Empty(t, body, "the write is not seen by a delta")

				env.Advance(backstop)

				body, _ = env.Get(t.Context(), etag)
			}

			if tt.wantAfterBody == "" {
				assert.Empty(t, body)
			} else {
				assert.JSONEq(t, tt.wantAfterBody, body)
			}
		})
	}
}

// scenarioSetRemovedWhileSpaced: members without a key move the count offset at every full read until the full reads
// are spaced out, where a delta tolerates a count that differs. Then the writer removes every flag and the set: the
// absent set is no delta, the file is read in full and the removed flags are not served.
func scenarioSetRemovedWhileSpaced(t *testing.T, factory Factory) {
	t.Helper()

	env, etag := seeded(t, factory)
	set := keysync.SetKey(Prefix)

	orphans := []string{keyC, Prefix + "d"}

	for _, orphan := range orphans {
		env.Stub.PutMember(set, orphan, now)

		_, etag = env.Get(t.Context(), etag)
	}

	stats, _ := env.Stats()
	require.Equal(t, len(orphans), stats.Offset, "the offset moved at full reads in a row")

	for _, member := range []string{keyA, keyB, keyC, Prefix + "d"} {
		env.Stub.DropMember(set, member)
	}

	env.Stub.Delete(keyA)
	env.Stub.Delete(keyB)

	// a read with fewer flags than held, none newer, may come from a store that is behind: held back for the grace
	env.Get(t.Context(), etag)
	env.Advance(deltaset.DefaultStaleGrace)

	body, _ := env.Get(t.Context(), etag)
	assert.JSONEq(t, `{}`, body, "the flags are gone: a set that is absent is read in full, not tolerated as a delta")
}

// scenarioRetainDuringPass: the file leaves the configuration while a pass of it is between its read and its answer.
// The state of the file is dropped, and what that pass built must not outlive it: when the file is read again with no
// flags, the answer is the empty file, not the one of the dropped state.
func scenarioRetainDuringPass(t *testing.T, factory Factory) {
	t.Helper()

	env := NewEnv(t, factory)

	env.Stub.Put(keyA, valA)
	env.Stub.Put(keyB, valB)

	env.Stub.Before("SCAN", func() {
		env.Stub.Before("SCAN", nil)
		env.Store.Retain([]string{OtherFile})
	})

	body, etag := env.Get(t.Context(), "")
	require.JSONEq(t, bodyAB, body)

	env.Stub.Delete(keyA)
	env.Stub.Delete(keyB)

	body, _ = env.Get(t.Context(), etag)
	assert.JSONEq(t, `{}`, body, "the flags are gone: the new state of the file is read, not the dropped one")
}
