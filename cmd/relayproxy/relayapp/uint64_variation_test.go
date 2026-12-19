package relayapp_test

import (
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

const (
	extYAML = "yaml"
	extTOML = "toml"
)

// TestUint64VariationValidationAgreesWithServing: a flag whose variation is an integer at or above the int64 limit is
// valid and served, or refused by validation and not served: the two answers agree in every format (issue #760).
// JSON and YAML refuse an integer above int64 in a variation (JSON serves int64 max as a float64, as GO Feature Flag
// does); TOML refuses it beyond int64 as GO Feature Flag does. The wanted values are what is served.
func TestUint64VariationValidationAgreesWithServing(t *testing.T) {
	t.Parallel()

	const (
		maxUint64 = "18446744073709551615"
		aboveInt  = "9223372036854775808"
		beyond    = "18446744073709551616"
		maxInt64  = "9223372036854775807"
	)

	formats := []struct {
		build func(number string) string
		// want is the value served for each number, empty when validation and serving both refuse it
		want map[string]string
		name string
		mime string
		ext  string
	}{
		{
			name: "json",
			mime: "application/json",
			ext:  extJSON,
			build: func(n string) string {
				return `{"big":{"variations":{"a":` + n + `,"b":1},"defaultRule":{"variation":"a"}},` +
					`"g":{"variations":{"a":1},"defaultRule":{"variation":"a"}}}`
			},
			want: map[string]string{
				maxUint64: "",
				aboveInt:  "",
				beyond:    "18446744073709552000",
				maxInt64:  "9223372036854776000",
			},
		},
		{
			name: "yaml", mime: "application/yaml", ext: extYAML,
			build: func(n string) string {
				return "big:\n  variations: {a: " + n + ", b: 1}\n  defaultRule: {variation: a}\n" +
					"g:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n"
			},
			want: map[string]string{maxUint64: "", aboveInt: "", beyond: "18446744073709552000", maxInt64: maxInt64},
		},
		{
			name: "toml", mime: "application/toml", ext: extTOML,
			build: func(n string) string {
				return "[big.variations]\na = " + n + "\nb = 1\n[big.defaultRule]\nvariation = \"a\"\n" +
					"[g.variations]\na = 1\n[g.defaultRule]\nvariation = \"a\"\n"
			},
			want: map[string]string{maxUint64: "", aboveInt: "", beyond: "", maxInt64: maxInt64},
		},
	}

	for _, format := range formats {
		for _, number := range []string{maxUint64, aboveInt, beyond, maxInt64} {
			t.Run(format.name+" "+number, func(t *testing.T) {
				t.Parallel()

				checkUint64Row(t, format.mime, format.ext, format.build(number), format.want[number])
			})
		}
	}
}

// checkUint64Row validates a flag file and serves it, and compares: want is the value served, empty when both refuse.
func checkUint64Row(t *testing.T, mime, ext, text, want string) {
	t.Helper()

	rig := startRelay(t, &rigOptions{inProcess: true, extra: "auth:\n  adminKeys: [" + adminKey + "]\n"})
	rig.awaitGeneration(1)

	vstatus, vbody := doRequest(t, http.MethodPost, rig.opsURL+pathValidate, text,
		http.Header{headerAPIKey: {adminKey}, headerContentType: {mime}})
	file := "flags/" + flagsObject + "." + ext

	rig.store.gen++
	rig.store.put(file, []byte(text))
	rig.store.put("flagsets/"+tenantSet+".yaml",
		[]byte("name: "+tenantSet+"\napiKeys: ["+tenantKey+"]\nflags:\n  - {key: "+file+"}\n"))

	wantServed := want != ""
	settleUint64Row(t, rig, wantServed)

	status, body := doRequest(t, http.MethodPost, rig.url+pathBulk+"/big", `{"context":{"targetingKey":"u1"}}`,
		http.Header{headerAPIKey: {tenantKey}, headerContentType: {mimeJSON}})

	served := status == http.StatusOK

	require.Equal(t, vstatus == http.StatusOK, served, "validate %d %s; serve %d %s", vstatus, vbody, status, body)
	assert.Equal(t, wantServed, served)

	// a refused file is named in the log, in every format
	if !wantServed {
		assert.Contains(t, rig.stderr.String(), file)
	}

	// the operator is told which flag holds the refused value (a TOML file is refused by its reader, with no flag)
	if !wantServed && ext != extTOML {
		assert.Contains(t, vbody, `"flag":"big"`)
	}

	if wantServed {
		assert.Contains(t, body, `"value":`+want+",")
	}
}

// settleUint64Row lets the reader take the passes that the row needs: a refused JSON or YAML file makes no generation,
// the second complete pass tells its problem; a refused TOML file makes one (the flag is dropped).
func settleUint64Row(t *testing.T, rig *relayRig, served bool) {
	t.Helper()

	switch {
	case served:
		rig.poll()
	default:
		passWithoutGeneration(t, rig, 2)
	}

	if !served {
		rig.awaitPassesHandled(adminKey)
	}
}

// passWithoutGeneration lets the reader end the given number of passes after the one that ended last.
func passWithoutGeneration(t *testing.T, rig *relayRig, passes int) {
	t.Helper()

	require.True(t, waitSignal(rig.sched.entered), "the reader did not end its round")

	for range passes {
		require.True(t, sendSignal(rig.sched.release), "the reader is not waiting for a tick")
		require.True(t, waitSignal(rig.sched.entered), "the reader did not end its next round")
	}
}

func waitSignal(ch <-chan struct{}) bool {
	select {
	case <-ch:
		return true
	case <-time.After(waitBound):
		return false
	}
}

func sendSignal(ch chan<- struct{}) bool {
	select {
	case ch <- struct{}{}:
		return true
	case <-time.After(waitBound):
		return false
	}
}
