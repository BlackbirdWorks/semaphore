package relayapp_test

import (
	"net/http"
	"testing"
	"time"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"
)

// TestUint64VariationValidationAgreesWithServing: a flag whose variation is an integer at or above the int64 limit is
// valid and served, or refused by validation and not served: the two answers agree in every format (issue #760).
// GO Feature Flag reads such an integer in YAML as a uint64 (exact digits), in JSON as a float64, and refuses it in TOML
// beyond int64; the wanted values are what it serves.
func TestUint64VariationValidationAgreesWithServing(t *testing.T) {
	t.Parallel()

	const (
		maxUint64 = "18446744073709551615"
		aboveInt  = "9223372036854775808"
		maxInt64  = "9223372036854775807"
	)

	formats := []struct {
		name  string
		mime  string
		ext   string
		build func(number string) string
		// want is the value served for each number, empty when validation and serving both refuse it
		want map[string]string
	}{
		{
			name: "json", mime: "application/json", ext: "json",
			build: func(n string) string {
				return `{"big":{"variations":{"a":` + n + `,"b":1},"defaultRule":{"variation":"a"}},` +
					`"g":{"variations":{"a":1},"defaultRule":{"variation":"a"}}}`
			},
			want: map[string]string{maxUint64: "", aboveInt: "", maxInt64: "9223372036854776000"},
		},
		{
			name: "yaml", mime: "application/yaml", ext: "yaml",
			build: func(n string) string {
				return "big:\n  variations: {a: " + n + ", b: 1}\n  defaultRule: {variation: a}\n" +
					"g:\n  variations: {a: 1}\n  defaultRule: {variation: a}\n"
			},
			want: map[string]string{maxUint64: "", aboveInt: "", maxInt64: maxInt64},
		},
		{
			name: "toml", mime: "application/toml", ext: "toml",
			build: func(n string) string {
				return "[big.variations]\na = " + n + "\nb = 1\n[big.defaultRule]\nvariation = \"a\"\n" +
					"[g.variations]\na = 1\n[g.defaultRule]\nvariation = \"a\"\n"
			},
			want: map[string]string{maxUint64: "", aboveInt: "", maxInt64: maxInt64},
		},
	}

	for _, format := range formats {
		for _, number := range []string{maxUint64, aboveInt, maxInt64} {
			t.Run(format.name+" "+number, func(t *testing.T) {
				t.Parallel()

				text := format.build(number)
				rig := startRelay(t, &rigOptions{inProcess: true, extra: "auth:\n  adminKeys: [" + adminKey + "]\n"})
				rig.awaitGeneration(1)

				vstatus, vbody := doRequest(t, http.MethodPost, rig.opsURL+pathValidate, text,
					http.Header{headerAPIKey: {adminKey}, headerContentType: {format.mime}})

				rig.store.gen++
				rig.store.put("flags/"+flagsObject+"."+format.ext, []byte(text))
				rig.store.put("flagsets/"+tenantSet+".yaml",
					[]byte("name: "+tenantSet+"\napiKeys: ["+tenantKey+"]\nflags:\n  - {key: flags/"+flagsObject+"."+format.ext+"}\n"))

				// a refused JSON or YAML file makes no generation: the reader ends passes, and the second complete one
				// tells the problem. A refused TOML file makes one (the flag is dropped).
				wantServed := format.want[number] != ""
				switch {
				case wantServed:
					rig.poll()
				case format.ext == "toml":
					rig.poll()

					for range 2 {
						require.True(t, sendSignal(rig.sched.release))
						require.True(t, waitSignal(rig.sched.entered))
					}
				default:
					passWithoutGeneration(t, rig, 2)
				}

				if !wantServed {
					rig.awaitPassesHandled(adminKey)
				}

				headers := http.Header{headerAPIKey: {tenantKey}, headerContentType: {mimeJSON}}
				status, body := doRequest(t, http.MethodPost, rig.url+pathBulk+"/big",
					`{"context":{"targetingKey":"u1"}}`, headers)

				valid := vstatus == http.StatusOK
				served := status == http.StatusOK

				require.Equal(t, valid, served, "validate %d %s; serve %d %s", vstatus, vbody, status, body)

				want := format.want[number]
				assert.Equal(t, wantServed, served)

				// a refused TOML file is counted in the reload line only (objects.invalid), it is not named
				if !wantServed && format.ext != "toml" {
					assert.Contains(t, rig.stderr.String(), "flags/"+flagsObject+"."+format.ext)
				}

				if want != "" {
					assert.Contains(t, body, `"value":`+want+",")
				}
			})
		}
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
