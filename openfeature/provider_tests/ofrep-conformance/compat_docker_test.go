//go:build docker

package ofrepconformance_test

import (
	"context"
	"encoding/json/jsontext"
	"fmt"
	"maps"
	"math"
	"slices"
	"strconv"
	"testing"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
	"github.com/testcontainers/testcontainers-go"
	"github.com/testcontainers/testcontainers-go/wait"
	"github.com/valkey-io/valkey-go"
)

const (
	// valkeyService names the Valkey of ../compose.yaml, the one service that is not a driver.
	valkeyService = "valkey"
	valkeyPort    = "6379/tcp"
	// setMarker stands in the segments of a compatibility row for the name of its flag set.
	setMarker = "@SET@"

	segSnapSmall = "-snap-small"
	verSuffix    = "-ver"

	segMember            = "alice"
	nonMember            = "dave"
	attrNumber           = "n"
	compatFallback       = "code-default"
	segOn                = "on"
	segOff               = "off"
	valueHit             = "hit"
	compatReasonStatic   = "STATIC"
	compatReasonMatch    = "TARGETING_MATCH"
	compatReasonDefault  = "DEFAULT"
	compatReasonDisabled = "DISABLED"

	typeInteger = "integer"
	typeFloat   = "float"
	typeObject  = "object"

	bucketKeys = 300
)

// audiences is the segment store of the compatibility rows.
type audiences struct {
	client  valkey.Client
	address string
}

// compatAnswer is what a provider answers for one flag.
type compatAnswer struct {
	Value     any
	Reason    string
	ErrorCode string
}

// compatCase is one flag evaluated in process and by the relay, with what each must answer.
type compatCase struct {
	attrs map[string]any
	// wantWASM is what the in process clients answer whose evaluator is the 32 bit WebAssembly module (all but Go):
	// a number above 2^31-1 in the context does not compare there as it does in the relay.
	wantWASM                *compatAnswer
	name, typ, flag, key    string
	wantRemote, wantProcess compatAnswer
	// notOn are the images whose SDK cannot hold the number of the context (docs/driver.md of ofrep-providers).
	notOn []string
}

// compatPair is the in process client of a row and the remote client of the same image.
type compatPair struct{ process, remote sdkClient }

func startAudiences(t *testing.T, image string) *audiences {
	t.Helper()

	ctr, err := testcontainers.Run(t.Context(), image,
		testcontainers.WithExposedPorts(valkeyPort),
		testcontainers.WithWaitStrategyAndDeadline(driverStartTimeout,
			wait.ForLog("Ready to accept connections")),
	)
	testcontainers.CleanupContainer(t, ctr)
	require.NoError(t, err)

	address, err := ctr.PortEndpoint(t.Context(), valkeyPort, "")
	require.NoError(t, err)

	client, err := valkey.NewClient(valkey.ClientOption{InitAddress: []string{address}, ForceSingleClient: true})
	require.NoError(t, err)
	t.Cleanup(client.Close)

	return &audiences{client: client, address: address}
}

func (a *audiences) members(ctx context.Context, t require.TestingT, key, version string, members ...string) {
	require.NoError(t, a.client.Do(ctx, a.client.B().Sadd().Key(key).Member(members...).Build()).Error())
	require.NoError(t, a.client.Do(ctx, a.client.B().Set().Key(key+verSuffix).Value(version).Build()).Error())
}

// seed writes the segments of one row, before the relay loads them.
func (a *audiences) seed(t *testing.T, set string) {
	t.Helper()

	a.members(t.Context(), t, set+segSnapSmall, "1", segMember)
	a.members(t.Context(), t, set+"-snap-over", "1", segMember, "bob", "carol")
	a.members(t.Context(), t, set+"-lookup-seg", "1", segMember)
}

func defaultOf(typ string) (jsontext.Value, any) {
	switch typ {
	case typeBoolean:
		return jsontext.Value(`false`), false
	case typeInteger:
		return jsontext.Value(`-7`), float64(-7)
	case typeFloat:
		return jsontext.Value(`-7.5`), -7.5
	case typeObject:
		return jsontext.Value(`{"default":true}`), map[string]any{"default": true}
	default:
		return jsontext.Value(`"` + compatFallback + `"`), compatFallback
	}
}

// refused is what an in process provider answers for a flag the configuration route serves disabled.
func refused(typ string) compatAnswer {
	_, fallback := defaultOf(typ)

	return compatAnswer{Value: fallback, Reason: compatReasonDisabled}
}

// same is a case that the relay and the in process provider answer alike.
func same(typ, flag string, attrs map[string]any, want compatAnswer) compatCase {
	return compatCase{name: flag, typ: typ, flag: flag, attrs: attrs, wantRemote: want, wantProcess: want}
}

// refuse expects the flag of the case to be refused in process: the configuration route refuses a flag that holds a
// number outside the 32 bit range.
func (c *compatCase) refuse() { c.wantProcess = refused(c.typ) }

// numberCases are the flags of four numbers around the 32 bit range and the range of a float64.
func numberCases() []compatCase {
	numbers := []struct {
		tag   string
		value int64
	}{{"max31m1", math.MaxInt32}, {"p31", 1 << 31}, {"p32p1", 1<<32 + 1}, {"p53", 1 << 53}}

	out := make([]compatCase, 0, len(numbers)*5)

	for _, row := range numbers {
		attr := map[string]any{attrNumber: row.value}
		// the next number that a float64 holds: above 2^53 the number after it is not representable
		next := map[string]any{attrNumber: row.value + 1 + row.value>>53}
		wide, widest := row.value >= 1<<31, row.value >= 1<<53
		hit := compatAnswer{Value: valueHit, Reason: compatReasonMatch}

		integer := same(typeInteger, "compat_int_"+row.tag, nil,
			compatAnswer{Value: float64(row.value), Reason: compatReasonStatic})
		float := same(typeFloat, "compat_float_"+row.tag, nil,
			compatAnswer{Value: float64(row.value) + 0.5, Reason: compatReasonStatic})
		equal := same(typeString, "compat_eq_"+row.tag, attr, hit)
		greater := same(typeString, "compat_gt_"+row.tag, next, hit)
		// the reason of a default rule that follows targeting rules is TARGETING_MATCH from the relay (OFREP) and
		// DEFAULT from an evaluator
		noMatch := same(typeString, "compat_gt_"+row.tag, attr, compatAnswer{Value: missed, Reason: compatReasonMatch})
		noMatch.name += " no match"
		noMatch.wantProcess.Reason = compatReasonDefault

		if wide {
			integer.refuse()
			equal.refuse()
			greater.refuse()
			noMatch.refuse()
		} else {
			greater.wantWASM = &compatAnswer{Value: missed, Reason: compatReasonDefault}
		}

		if widest {
			float.refuse()
		}

		cases := []compatCase{integer, float, equal, greater, noMatch}

		if widest {
			for idx := range cases {
				if cases[idx].attrs != nil {
					cases[idx].notOn = []string{imageJS, imageDotnet}
				}
			}
		}

		out = append(out, cases...)
	}

	return out
}

func compatCases() []compatCase {
	vip := map[string]any{"tier": "vip"}
	hit := compatAnswer{Value: valueHit, Reason: compatReasonMatch}
	disabled := compatAnswer{Value: compatFallback, Reason: compatReasonDisabled}

	// the Go 386 build agrees with the relay on the two logic flags; the WebAssembly evaluator does not
	logic := func(flag string, wide int64) compatCase {
		out := same(typeString, flag, map[string]any{attrNumber: wide}, hit)
		out.wantWASM = &compatAnswer{Value: missed, Reason: compatReasonDefault}

		return out
	}

	return append(numberCases(),
		same(typeObject, "compat_object_nested", nil, compatAnswer{
			Value:  map[string]any{"n": float64(3000000000), "list": []any{float64(3000000000), 1.5}},
			Reason: compatReasonStatic,
		}),
		// JSON Logic arithmetic on narrow literals whose result is wide: both sides do it on float64
		logic("compat_logic_mult", 10_000_000_000),
		logic("compat_logic_sum", 4_000_000_000),
		same(typeString, "compat_experiment_running", vip, compatAnswer{Value: segOn, Reason: compatReasonMatch}),
		same(typeString, "compat_experiment_ended", vip, disabled),
		same(typeString, "compat_experiment_pending", vip, disabled),
	)
}

// segmentCases are the flags that name a segment: a static or snapshot one within the bound is written into the rules
// that in process clients get; a larger one, a lookup segment and a segment that no source defines refuse the flag.
func segmentCases() []compatCase {
	member := compatAnswer{Value: segOn, Reason: compatReasonMatch}
	off := compatAnswer{Value: segOff, Reason: compatReasonMatch}
	processOff := compatAnswer{Value: segOff, Reason: compatReasonDefault}
	denied := refused(typeString)
	plain := compatAnswer{Value: "plain", Reason: compatReasonStatic}

	segment := func(flag, key string, remote, process compatAnswer) compatCase {
		return compatCase{
			name: flag + " " + key, typ: typeString, flag: flag, key: key,
			wantRemote: remote, wantProcess: process,
		}
	}

	out := []compatCase{ //nolint:prealloc // the rows of the unreachable store follow the literal
		segment("compat_segment_static", segMember, member, member),
		segment("compat_segment_static", "bob", off, processOff),
		segment("compat_segment_unresolved", segMember, off, denied),
		segment("seg_plain", segMember, plain, plain),
		segment("seg_static_small", segMember, member, member),
		segment("seg_static_small", nonMember, off, processOff),
		segment("seg_static_over", segMember, member, denied),
		segment("seg_static_over", nonMember, off, denied),
		segment("seg_snap_small", segMember, member, member),
		segment("seg_snap_small", nonMember, off, processOff),
		segment("seg_snap_over", segMember, member, denied),
		segment("seg_snap_over", nonMember, off, denied),
		segment("seg_lookup", segMember, member, denied),
		segment("seg_lookup", nonMember, off, denied),
		segment("seg_unresolved", segMember, off, denied),
	}

	// nothing listens behind the store of these segments: the relay answers by their onError (non member)
	for _, flag := range []string{"compat_segment_snapshot", "compat_segment_lookup"} {
		for _, key := range []string{segMember, "bob"} {
			out = append(out, segment(flag, key, off, denied))
		}
	}

	return out
}

// remoteWant is what the remote client of an image answers where its SDK differs from the relay: Java and .NET hold an
// integer flag in 32 bits, Java reads a whole number as no float, and Java surfaces a disabled flag as not found.
func remoteWant(image string, each *compatCase) compatAnswer {
	want := each.wantRemote
	_, fallback := defaultOf(each.typ)
	failed := func(code string) compatAnswer {
		return compatAnswer{Value: fallback, Reason: reasonError, ErrorCode: code}
	}
	number, isNumber := want.Value.(float64)
	wideInteger := each.typ == typeInteger && isNumber && number > math.MaxInt32

	switch {
	case image == imageDotnet && wideInteger:
		return failed("PARSE_ERROR")
	case image == imageJava && (wideInteger || each.flag == "compat_float_p53"):
		return failed("TYPE_MISMATCH")
	case image == imageJava && want.Reason == compatReasonDisabled:
		return failed("FLAG_NOT_FOUND")
	default:
		return want
	}
}

func startPair(ctx context.Context, t *testing.T, r *driverRow) compatPair {
	t.Helper()

	remote := *r
	remote.client.kind = kindGoff
	pair := compatPair{
		process: newSDKClient(r.driverURL, r.set),
		remote:  newSDKClient(r.driverURL, r.set+"-remote"),
	}

	require.Nil(t, pair.process.create(ctx, t, r.config(r.key, nil)))
	require.Nil(t, pair.remote.create(ctx, t, remote.config(r.key, nil)))

	return pair
}

func compatEvaluate(
	ctx context.Context, t require.TestingT, sdk sdkClient, typ, flag, key string, attrs map[string]any,
) compatAnswer {
	evalContext := map[string]any{targetingKey: key}
	maps.Copy(evalContext, attrs)

	fallback, _ := defaultOf(typ)
	got := sdk.evaluate(ctx, t, &evaluationRequest{FlagKey: flag, Type: typ, Default: fallback, Context: evalContext})

	return compatAnswer{Value: got.Value, Reason: got.Reason, ErrorCode: got.ErrorCode}
}

func (p compatPair) check(ctx context.Context, t *testing.T, r *driverRow, cases []compatCase) {
	t.Helper()

	for idx := range cases {
		each := &cases[idx]
		if slices.Contains(each.notOn, r.client.image) {
			continue
		}

		key := each.key
		if key == "" {
			key = segMember
		}

		wantProcess := each.wantProcess
		if each.wantWASM != nil && r.client.image != imageGo {
			wantProcess = *each.wantWASM
		}

		t.Run(each.name, func(t *testing.T) {
			assert.Equal(t, remoteWant(r.client.image, each),
				compatEvaluate(ctx, t, p.remote, each.typ, each.flag, key, each.attrs), "remote")
			assert.Equal(t, wantProcess,
				compatEvaluate(ctx, t, p.process, each.typ, each.flag, key, each.attrs), "in process")
		})
	}
}

// buckets holds when a percentage rollout puts every key into the same bucket in process as the relay does.
func (p compatPair) buckets(ctx context.Context, t *testing.T) {
	t.Helper()

	counts := map[string]int{}

	for i := range bucketKeys {
		key := "user-" + strconv.Itoa(i)
		remote := compatEvaluate(ctx, t, p.remote, typeString, "compat_percentage", key, nil)
		process := compatEvaluate(ctx, t, p.process, typeString, "compat_percentage", key, nil)

		assert.Equal(t, remote.Value, process.Value, "key %s", key)

		counts[fmt.Sprint(remote.Value)]++
	}

	assert.Len(t, counts, 2, "both variations are served: %v", counts)
	assert.Equal(t, bucketKeys, counts[segOn]+counts[segOff])
}

// snapshotRefresh changes the members of a snapshot segment: both providers follow, and the in process one is refused
// the flag once the segment grows past the bound.
func (p compatPair) snapshotRefresh(ctx context.Context, t *testing.T, r *driverRow) {
	t.Helper()

	member := compatAnswer{Value: segOn, Reason: compatReasonMatch}
	ask := func(c require.TestingT, sdk sdkClient, flag, key string) compatAnswer {
		return compatEvaluate(ctx, c, sdk, typeString, flag, key, nil)
	}

	r.audiences.members(ctx, t, r.set+segSnapSmall, "2", nonMember)

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Equal(c, member, ask(c, p.remote, "seg_snap_small", nonMember), "remote")
		assert.Equal(c, member, ask(c, p.process, "seg_snap_small", nonMember), "in process")
	}, rowTimeout/2, changeCheck)

	r.audiences.members(ctx, t, r.set+segSnapSmall, "3", "erin")

	require.EventuallyWithT(t, func(c *assert.CollectT) {
		assert.Equal(c, member, ask(c, p.remote, "seg_snap_small", "erin"), "remote")
		assert.Equal(c, refused(typeString), ask(c, p.process, "seg_snap_small", segMember), "in process")
		assert.Equal(c, refused(typeString), ask(c, p.process, "seg_snap_small", "erin"), "in process")
	}, rowTimeout/2, changeCheck)

	plain := compatAnswer{Value: "plain", Reason: compatReasonStatic}
	assert.Equal(t, plain, ask(t, p.remote, "seg_plain", segMember), "remote")
	assert.Equal(t, plain, ask(t, p.process, "seg_plain", segMember), "in process")
}

// compatFeature runs the same flags through a provider that evaluates in its own process and through one that asks the
// relay: a flag works in process when both answer the same, or the flag is refused to the in process one.
func compatFeature(ctx context.Context, t *testing.T, r *driverRow) {
	t.Helper()

	pair := startPair(ctx, t, r)

	pair.check(ctx, t, r, append(compatCases(), segmentCases()...))
	pair.buckets(ctx, t)
	pair.snapshotRefresh(ctx, t, r)
}
