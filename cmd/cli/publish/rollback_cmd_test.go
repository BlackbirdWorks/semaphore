package publish_test

import (
	"encoding/json"
	"testing"
	"testing/fstest"

	"github.com/stretchr/testify/assert"
	"github.com/stretchr/testify/require"

	"github.com/blackbirdworks/semaphore/cmd/cli/helper"
	"github.com/blackbirdworks/semaphore/controlplane"
)

const (
	historyOne      = "manifests/history/stable/1.yaml"
	historyTwo      = "manifests/history/stable/2.yaml"
	historyThree    = "manifests/history/stable/3.yaml"
	otherConnection = "elsewhere-conn"
	checkoutV2      = `checkout-new:
  variations:
    "on": true
    "off": false
  defaultRule:
    variation: "on"
`
)

// secondTree is the source tree of generation 2: other flags, the same flag-set document.
func secondTree() fstest.MapFS {
	tree := sourceTree()
	tree["flags/checkout.yaml"] = &fstest.MapFile{Data: []byte(checkoutV2)}

	return tree
}

func TestRollbackCmd(t *testing.T) {
	t.Parallel()

	tests := []struct {
		damage         func(rig *harness)
		name           string
		wantErr        string
		wantStdout     string
		wantStderr     string
		args           []string
		wantCode       int
		wantGeneration uint64
	}{
		{
			name: "restores generation 1 as generation 3", args: withTarget("rollback", "--to", "1"),
			wantGeneration: 3, wantStdout: "rolled back to generation 1: wrote generation 3 (was 2) to " + manifestKey +
				", channel stable\nchecked 2 objects, skipped 0 (other connections)\n" +
				"requests: 3 get, 2 head, 2 put\n",
		},
		{
			name: "an explicit generation", args: withTarget("rollback", "--to", "1", "--generation", "9"),
			wantGeneration: 9, wantStdout: "rolled back to generation 1: wrote generation 9 (was 2)",
		},
		{
			name:           "dry run writes nothing",
			args:           withTarget("rollback", "--to", "1", "--dry-run"),
			wantGeneration: 2,
			wantStdout:     "dry run: would write generation 3 (the bucket holds 2) with the objects of generation 1",
		},
		{
			name:           "the target is the current content: no change",
			args:           withTarget("rollback", "--to", "2"),
			wantGeneration: 2,
			wantStdout:     "no change: " + manifestKey + " already lists the objects of generation 2; nothing written",
		},
		{
			name: "a generation that does not increase", args: withTarget("rollback", "--to", "1", "--generation", "2"),
			wantCode: helper.ExitInvalid, wantErr: "requested 2, the bucket holds 2", wantGeneration: 2,
		},
		{
			name: "the history copy of the live manifest has other bytes", args: withTarget("rollback", "--to", "1"),
			wantCode: helper.ExitVerify, wantErr: "the history copy of a generation holds other content: " + historyTwo,
			wantGeneration: 2, damage: func(rig *harness) { rig.fake.Seed(historyTwo, []byte("other")) },
		},
		{
			name: "no manifest in the bucket", args: withTarget("rollback", "--to", "1"), wantCode: helper.ExitVerify,
			wantErr: "no manifest", damage: func(rig *harness) { rig.fake.Remove(manifestKey) },
		},
		{
			name: "a generation above the current one", args: withTarget("rollback", "--to", "5"),
			wantCode: helper.ExitInvalid, wantErr: "cannot roll back to generation 5, the bucket holds 2",
			wantGeneration: 2,
		},
		{
			name: "no history copy", args: withTarget("rollback", "--to", "1"), wantCode: helper.ExitVerify,
			wantErr: "no history copy of that generation: " + historyOne, wantGeneration: 2,
			damage: func(rig *harness) { rig.fake.Remove(historyOne) },
		},
		{
			name: "a missing object is named", args: withTarget("rollback", "--to", "1"), wantCode: helper.ExitVerify,
			wantErr: "no longer exists: checkout (" + checkoutKey + ")", wantGeneration: 2,
			damage: func(rig *harness) { rig.fake.Remove(checkoutKey) },
		},
		{
			name: "a corrupted object", args: withTarget("rollback", "--to", "1"), wantCode: helper.ExitVerify,
			wantErr: checkoutKey + " has another sha256", wantGeneration: 2,
			damage: func(rig *harness) {
				body, _ := rig.fake.Body(checkoutKey)
				body[0] ^= 0x01
				rig.fake.Seed(checkoutKey, body)
			},
		},
		{
			name: "a lost race", args: withTarget("rollback", "--to", "1"), wantCode: helper.ExitConflict,
			wantErr: "the manifest changed since it was read", wantGeneration: 2,
			damage: func(rig *harness) {
				rig.fake.Before = func(call string) error {
					if call == "PUT "+manifestKey+" if-match="+rig.fake.ETag(manifestKey) {
						return apiError("PreconditionFailed")
					}

					return nil
				}
			},
		},
		{
			name:           "the history copy cannot be written: the generation is live",
			args:           withTarget("rollback", "--to", "1"),
			wantCode:       helper.ExitTransport,
			wantErr:        "history copy of the manifest could not be written",
			wantStderr:     "generation 3 is live; only its history copy failed\n",
			wantGeneration: 3,
			damage: func(rig *harness) {
				rig.fake.Before = func(call string) error {
					if call == "PUT "+historyThree+" create" {
						return apiError("InternalError")
					}

					return nil
				}
			},
		},
		{
			name: "a store failure", args: withTarget("rollback", "--to", "1"), wantCode: helper.ExitTransport,
			wantErr: "GetObject " + historyOne, wantGeneration: 2,
			damage: func(rig *harness) {
				rig.fake.Before = func(call string) error {
					if call == "GET "+historyOne {
						return apiError("InternalError")
					}

					return nil
				}
			},
		},
		{
			name: "--to is required", args: withTarget("rollback"), wantCode: helper.ExitFailure,
			wantErr: "missing flags: --to=GENERATION", wantGeneration: 2,
		},
		{
			name: "--to 0 is refused", args: withTarget("rollback", "--to", "0"), wantCode: helper.ExitInvalid,
			wantErr: "must be 1 or more", wantGeneration: 2,
		},
		{
			name:           "--replace-invalid-manifest does not apply",
			args:           withTarget("rollback", "--to", "1", "--replace-invalid-manifest"),
			wantCode:       helper.ExitFailure,
			wantErr:        "--replace-invalid-manifest does not apply to rollback",
			wantGeneration: 2,
		},
		{
			name:           "an output that is neither text nor json",
			args:           withTarget("rollback", "--to", "1", "-o", "yaml"),
			wantCode:       helper.ExitFailure,
			wantErr:        "--output must be text or json, not \"yaml\"",
			wantGeneration: 2,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newHarness(t, sourceTree())
			rig.publishOnce(t)

			rig.trees[srcDir] = secondTree()
			rig.publishOnce(t)

			if tt.damage != nil {
				tt.damage(rig)
			}

			stdout, stderr, err := rig.run(t, tt.args...)

			if tt.wantCode == 0 {
				require.NoError(t, err)
			} else {
				require.Error(t, err)
				assert.Equal(t, tt.wantCode, helper.ExitCodeOf(err))
				assert.Contains(t, err.Error(), tt.wantErr)
			}

			assert.Contains(t, stdout, tt.wantStdout)
			assert.Equal(t, tt.wantStderr, stderr)

			rig.fake.Before = nil

			live, found := rig.fake.Body(manifestKey)
			if found {
				manifest, _, uerr := controlplane.UnmarshalManifest(live)
				require.NoError(t, uerr)
				assert.Equal(t, tt.wantGeneration, manifest.Generation)
			}

			assert.NotContains(t, stdout+stderr, canaryAPIKey)
			assert.NotContains(t, stdout+stderr, canarySecret)
		})
	}
}

func TestRollbackCmdJSON(t *testing.T) {
	t.Parallel()

	rig := newHarness(t, sourceTree())
	rig.publishOnce(t)

	rig.trees[srcDir] = secondTree()
	rig.publishOnce(t)

	stdout, _, err := rig.run(t, withTarget("rollback", "--to", "1", "-o", "json")...)
	require.NoError(t, err)

	var got struct {
		Channel    string   `json:"channel"`
		HistoryKey string   `json:"historyKey"`
		Skipped    []string `json:"skipped"`
		Objects    []struct {
			Name   string `json:"name"`
			Status string `json:"status"`
		} `json:"objects"`
		Generation         uint64 `json:"generation"`
		PreviousGeneration uint64 `json:"previousGeneration"`
		RolledBackTo       uint64 `json:"rolledBackTo"`
		Checked            int    `json:"checked"`
		Changed            bool   `json:"changed"`
		Written            bool   `json:"written"`
	}

	require.NoError(t, json.Unmarshal([]byte(stdout), &got))
	assert.Equal(t, "stable", got.Channel)
	assert.Equal(t, historyThree, got.HistoryKey)
	assert.Equal(t, []string{}, got.Skipped)
	assert.Equal(t, uint64(3), got.Generation)
	assert.Equal(t, uint64(2), got.PreviousGeneration)
	assert.Equal(t, uint64(1), got.RolledBackTo)
	assert.Equal(t, 2, got.Checked)
	assert.True(t, got.Changed)
	assert.True(t, got.Written)
	assert.Equal(t, "checkout", got.Objects[0].Name)
	assert.Equal(t, "present", got.Objects[0].Status)

	third, _ := rig.fake.Body(historyThree)
	live, _ := rig.fake.Body(manifestKey)
	assert.Equal(t, live, third, "the history copy of generation 3 is the live manifest")
}

func TestRollbackCmdJSONError(t *testing.T) {
	t.Parallel()

	rig := newHarness(t, sourceTree())
	rig.publishOnce(t)

	stdout, _, err := rig.run(t, withTarget("rollback", "--to", "7", "-o", "json")...)
	require.Error(t, err)
	assert.Equal(t, helper.ExitInvalid, helper.ExitCodeOf(err))
	assert.Contains(t, stdout, "cannot roll back to generation 7")
}

func TestRollbackCmdDirectoryNamedRollback(t *testing.T) {
	t.Parallel()

	rig := newHarness(t, sourceTree())
	rig.trees["./rollback"] = sourceTree()

	stdout, _, err := rig.run(t, withTarget("./rollback")...)
	require.NoError(t, err)
	assert.Contains(t, stdout, publishedGen1)
}

func TestPublishHistoryCopyFailure(t *testing.T) {
	t.Parallel()

	tests := []struct {
		fail     string
		name     string
		wantCode int
	}{
		{name: "the store fails", fail: "InternalError", wantCode: helper.ExitTransport},
		{name: "the copy is refused and gone", fail: "PreconditionFailed", wantCode: helper.ExitTransport},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newHarness(t, sourceTree())
			rig.fake.Before = func(call string) error {
				if call == "PUT "+historyOne+" create" {
					return apiError(tt.fail)
				}

				return nil
			}

			_, stderr, err := rig.run(t, withTarget(srcDir)...)
			require.Error(t, err)
			assert.Equal(t, tt.wantCode, helper.ExitCodeOf(err))
			assert.Contains(t, err.Error(), "history copy of the manifest could not be written")
			assert.Equal(t, "generation 1 is live; only its history copy failed\n", stderr)

			_, found := rig.fake.Body(manifestKey)
			assert.True(t, found, "the manifest is live")
		})
	}
}

func TestRollbackWarnsAboutObjectsItDidNotCheck(t *testing.T) {
	t.Parallel()

	rig := newHarness(t, sourceTree())

	seed := func(key string, generation uint64, name string) {
		body, err := controlplane.MarshalManifest(&controlplane.Manifest{
			Channel: chanStable, Generation: generation,
			Objects: []controlplane.ManifestObject{{
				Name: name, Kind: controlplane.KindFlags, Connection: otherConnection, Key: "k-" + name, Format: "yaml",
				Checksum: controlplane.ChecksumOf([]byte("x")), Size: 1,
			}},
		})
		require.NoError(t, err)
		rig.fake.Seed(key, body)
	}

	seed(historyOne, 1, "elsewhere")
	seed(historyTwo, 2, "elsewhere-two")
	seed(manifestKey, 2, "elsewhere-two")

	_, stderr, err := rig.run(t, withTarget("rollback", "--to", "1")...)
	require.NoError(t, err)
	assert.Equal(t, "warning: 1 object(s) belong to other connections and were NOT checked "+
		"(this client reads one bucket): elsewhere\n", stderr)
}
