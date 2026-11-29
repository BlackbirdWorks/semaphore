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
	controlBucket     = "acme-control"
	canaryManifestKey = "manifests/canary.yaml"
	historyFour       = "manifests/history/stable/4.yaml"
)

// canaryFlagsKey is the key of the flag file of secondTree.
func canaryFlagsKey(t *testing.T) string {
	t.Helper()

	key, err := controlplane.ObjectKey(controlplane.ChecksumOf([]byte(checkoutV2)), controlplane.FormatYAML)
	require.NoError(t, err)

	return key
}

// promoteRig publishes three generations to stable (the first and the last with the same content) and one to canary
// (other flags), so that the generation of the target is above the one of the source.
func promoteRig(t *testing.T, canary fstest.MapFS) *harness {
	t.Helper()

	rig := newHarness(t, sourceTree())
	rig.publishOnce(t)

	rig.trees[srcDir] = secondTree()
	rig.publishOnce(t)

	rig.trees[srcDir] = sourceTree()
	rig.publishOnce(t)

	rig.trees[srcDir] = canary
	rig.publishOnce(t, optChannel, chanCanary)

	return rig
}

func promoteArgs(args ...string) []string {
	return withTarget(append([]string{promoteWord}, args...)...)
}

// promoteCmdCase is one row of the tests of publish promote.
type promoteCmdCase struct {
	damage         func(t *testing.T, rig *harness)
	canary         fstest.MapFS
	name           string
	wantErr        string
	wantStdout     string
	wantStderr     string
	wantKey        string
	args           []string
	wantCode       int
	wantGeneration uint64
}

func TestPromoteCmd(t *testing.T) {
	t.Parallel()

	tests := []promoteCmdCase{
		{
			name:           "promotes canary to stable as generation 4",
			args:           promoteArgs("--from", chanCanary, "--to", chanStable),
			wantGeneration: 4,
			wantStdout: "promoted channel canary generation 1 to channel stable: wrote generation 4 " +
				"(was 3) to " + manifestKey + "\nchecked 2 objects, skipped 0 (other connections)\n" +
				"requests: 3 get, 2 head, 2 put\n",
		},
		{
			name:           "an explicit generation",
			args:           promoteArgs("--from", chanCanary, "--to", chanStable, "--generation", "9"),
			wantGeneration: 9, wantStdout: "wrote generation 9 (was 3)",
		},
		{
			name:           "dry run writes nothing",
			args:           promoteArgs("--from", chanCanary, "--to", chanStable, "--dry-run"),
			wantGeneration: 3,
			wantStdout: "dry run: would write generation 4 of channel stable (it holds 3) with the objects of channel " +
				"canary generation 1 to " + manifestKey + "; nothing written",
		},
		{
			name:           "the target already lists these objects: no change",
			canary:         sourceTree(),
			args:           promoteArgs("--from", chanCanary, "--to", chanStable),
			wantGeneration: 3,
			wantStdout: "no change: channel stable already lists the objects of channel canary (generation 1); " +
				"nothing written",
		},
		{
			name:           "--create-target writes generation 1 of a new channel",
			wantKey:        "manifests/preview.yaml",
			args:           promoteArgs("--from", chanCanary, "--to", "preview", "--create-target"),
			wantGeneration: 1,
			wantStdout:     "promoted channel canary generation 1 to channel preview: wrote generation 1 (was 0)",
		},
	}

	runPromoteCmd(t, tests)
}

func TestPromoteCmd_Failures(t *testing.T) {
	t.Parallel()

	tests := []promoteCmdCase{
		{
			name:           "the first manifest of a target is not created by default",
			args:           promoteArgs("--from", chanCanary, "--to", "preview"),
			wantCode:       helper.ExitVerify,
			wantErr:        `the target channel has no manifest: channel "preview" at manifests/preview.yaml`,
			wantGeneration: 3,
		},
		{
			name:           "no manifest of the source channel",
			args:           promoteArgs("--from", "beta", "--to", chanStable),
			wantCode:       helper.ExitVerify,
			wantErr:        `the source channel has no manifest: channel "beta" at manifests/beta.yaml`,
			wantGeneration: 3,
		},
		{
			name: "the source key holds another channel", args: promoteArgs("--from", chanCanary, "--to", chanStable),
			wantCode: helper.ExitInvalid, wantErr: canaryManifestKey + ` holds channel "stable", want "canary"`,
			wantGeneration: 3,
			damage: func(_ *testing.T, rig *harness) {
				body, _ := rig.fake.Body(manifestKey)
				rig.fake.Seed(canaryManifestKey, body)
			},
		},
		{
			name:           "the same channel twice",
			args:           promoteArgs("--from", chanStable, "--to", chanStable),
			wantCode:       helper.ExitInvalid,
			wantErr:        `the source and the target are both channel "stable"`,
			wantGeneration: 3,
		},
		{
			name: "a channel name with a slash", args: promoteArgs("--from", "a/b", "--to", chanStable),
			wantCode: helper.ExitInvalid, wantErr: `channel "a/b" must not contain a slash`, wantGeneration: 3,
		},
		{
			name:           "--to is a dot segment",
			args:           promoteArgs("--from", chanCanary, "--to", ".."),
			wantCode:       helper.ExitInvalid,
			wantErr:        `--to: s3publish: invalid configuration: channel ".."`,
			wantGeneration: 3,
		},
		{
			name: "an explicit generation that does not increase",
			args: promoteArgs(
				"--from",
				chanCanary,
				"--to",
				chanStable,
				"--generation",
				"3",
			),
			wantCode:       helper.ExitInvalid,
			wantErr:        "requested 3, the bucket holds 3",
			wantGeneration: 3,
		},
		{
			name:           "the manifest of the source does not decode",
			args:           promoteArgs("--from", chanCanary, "--to", chanStable),
			wantCode:       helper.ExitVerify,
			wantErr:        "the manifest in the bucket is not readable: " + canaryManifestKey,
			wantGeneration: 3,
			damage:         func(_ *testing.T, rig *harness) { rig.fake.Seed(canaryManifestKey, []byte("not: a manifest")) },
		},
		{
			name: "the history copy of the live target has other bytes",
			args: promoteArgs("--from", chanCanary, "--to", chanStable), wantCode: helper.ExitVerify,
			wantErr:        "the history copy of a generation holds other content: " + historyThree,
			wantGeneration: 3,
			damage:         func(_ *testing.T, rig *harness) { rig.fake.Seed(historyThree, []byte("other")) },
		},
		{
			name: "a missing object is named", args: promoteArgs("--from", chanCanary, "--to", chanStable),
			wantCode: helper.ExitVerify, wantGeneration: 3,
			wantErr: "no longer exists: checkout (",
			damage: func(t *testing.T, rig *harness) {
				t.Helper()
				rig.fake.Remove(canaryFlagsKey(t))
			},
		},
		{
			name: "a corrupted object", args: promoteArgs("--from", chanCanary, "--to", chanStable),
			wantCode: helper.ExitVerify, wantGeneration: 3, wantErr: " has another sha256",
			damage: func(t *testing.T, rig *harness) {
				t.Helper()

				key := canaryFlagsKey(t)
				body, _ := rig.fake.Body(key)
				body[0] ^= 0x01
				rig.fake.Seed(key, body)
			},
		},
		{
			name:           "a lost race",
			args:           promoteArgs("--from", chanCanary, "--to", chanStable),
			wantCode:       helper.ExitConflict,
			wantErr:        "changed since it was read",
			wantGeneration: 3,
			damage: func(_ *testing.T, rig *harness) {
				rig.fake.Before = func(call string) error {
					if call == "PUT "+manifestKey+" if-match="+rig.fake.ETag(manifestKey) {
						return apiError("PreconditionFailed")
					}

					return nil
				}
			},
		},
		{
			name: "the history copy cannot be written: the generation is live",
			args: promoteArgs("--from", chanCanary, "--to", chanStable), wantCode: helper.ExitTransport,
			wantErr:    "history copy of the manifest could not be written",
			wantStderr: "generation 4 is live; only its history copy failed\n", wantGeneration: 4,
			damage: func(_ *testing.T, rig *harness) {
				rig.fake.Before = func(call string) error {
					if call == "PUT "+historyFour+" create" {
						return apiError("InternalError")
					}

					return nil
				}
			},
		},
		{
			name: "a store failure", args: promoteArgs("--from", chanCanary, "--to", chanStable),
			wantCode: helper.ExitTransport, wantErr: "GetObject " + canaryManifestKey, wantGeneration: 3,
			damage: func(_ *testing.T, rig *harness) {
				rig.fake.Before = func(call string) error {
					if call == "GET "+canaryManifestKey {
						return apiError("InternalError")
					}

					return nil
				}
			},
		},
		{
			name: "--from is required", args: promoteArgs("--to", chanStable), wantCode: helper.ExitFailure,
			wantErr: "missing flags: --from=CHANNEL", wantGeneration: 3,
		},
		{
			name: "--to is required", args: promoteArgs("--from", chanCanary), wantCode: helper.ExitFailure,
			wantErr: "missing flags: --to=CHANNEL", wantGeneration: 3,
		},
		{
			name:           "--channel does not apply",
			args:           promoteArgs("--from", chanCanary, "--to", chanStable, optChannel, "x"),
			wantCode:       helper.ExitFailure,
			wantErr:        "--channel and --manifest-key do not apply to promote",
			wantGeneration: 3,
		},
		{
			name:           "--manifest-key does not apply",
			args:           promoteArgs("--from", chanCanary, "--to", chanStable, optManifestKey, "m.yaml"),
			wantCode:       helper.ExitFailure,
			wantErr:        "--channel and --manifest-key do not apply to promote",
			wantGeneration: 3,
		},
		{
			name:           "--replace-invalid-manifest does not apply",
			args:           promoteArgs("--from", chanCanary, "--to", chanStable, "--replace-invalid-manifest"),
			wantCode:       helper.ExitFailure,
			wantErr:        "--replace-invalid-manifest does not apply to promote",
			wantGeneration: 3,
		},
		{
			name: "an output that is neither text nor json", wantCode: helper.ExitFailure, wantGeneration: 3,
			args:    promoteArgs("--from", chanCanary, "--to", chanStable, "-o", "yaml"),
			wantErr: "--output must be text or json, not \"yaml\"",
		},
	}

	runPromoteCmd(t, tests)
}

// runPromoteCmd runs every row on its own harness.
func runPromoteCmd(t *testing.T, tests []promoteCmdCase) {
	t.Helper()

	for i := range tests {
		tt := &tests[i]

		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			canary := tt.canary
			if canary == nil {
				canary = secondTree()
			}

			rig := promoteRig(t, canary)

			if tt.damage != nil {
				tt.damage(t, rig)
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

			key := tt.wantKey
			if key == "" {
				key = manifestKey
			}

			live, found := rig.fake.Body(key)
			if found {
				manifest, _, uerr := controlplane.UnmarshalManifest(live)
				require.NoError(t, uerr)
				assert.Equal(t, tt.wantGeneration, manifest.Generation)
			} else {
				assert.Zero(t, tt.wantGeneration, "no manifest at %s", key)
			}

			assert.NotContains(t, stdout+stderr, canaryAPIKey)
			assert.NotContains(t, stdout+stderr, canarySecret)
		})
	}
}

func TestPromoteCmdJSON(t *testing.T) {
	t.Parallel()

	rig := promoteRig(t, secondTree())

	stdout, _, err := rig.run(t, promoteArgs("--from", chanCanary, "--to", chanStable, "-o", "json")...)
	require.NoError(t, err)

	var got struct {
		From       string   `json:"from"`
		To         string   `json:"to"`
		HistoryKey string   `json:"historyKey"`
		Skipped    []string `json:"skipped"`
		Objects    []struct {
			Name   string `json:"name"`
			Status string `json:"status"`
		} `json:"objects"`
		Generation         uint64 `json:"generation"`
		PreviousGeneration uint64 `json:"previousGeneration"`
		SourceGeneration   uint64 `json:"sourceGeneration"`
		Checked            int    `json:"checked"`
		Changed            bool   `json:"changed"`
		Written            bool   `json:"written"`
	}

	require.NoError(t, json.Unmarshal([]byte(stdout), &got))
	assert.Equal(t, chanCanary, got.From)
	assert.Equal(t, chanStable, got.To)
	assert.Equal(t, historyFour, got.HistoryKey)
	assert.Equal(t, []string{}, got.Skipped)
	assert.Equal(t, uint64(4), got.Generation)
	assert.Equal(t, uint64(3), got.PreviousGeneration)
	assert.Equal(t, uint64(1), got.SourceGeneration)
	assert.Equal(t, 2, got.Checked)
	assert.True(t, got.Changed)
	assert.True(t, got.Written)
	assert.Equal(t, "checkout", got.Objects[0].Name)
	assert.Equal(t, "present", got.Objects[0].Status)

	fourth, _ := rig.fake.Body(historyFour)
	live, _ := rig.fake.Body(manifestKey)
	assert.Equal(t, live, fourth, "the history copy of generation 4 is the live manifest")
}

func TestPromoteCmdJSONError(t *testing.T) {
	t.Parallel()

	rig := promoteRig(t, secondTree())

	stdout, _, err := rig.run(t, promoteArgs("--from", "beta", "--to", chanStable, "-o", "json")...)
	require.Error(t, err)
	assert.Equal(t, helper.ExitVerify, helper.ExitCodeOf(err))
	assert.Contains(t, stdout, "the source channel has no manifest")
}

func TestPromoteCmdWarnsAboutObjectsItDidNotCheck(t *testing.T) {
	t.Parallel()

	rig := promoteRig(t, secondTree())

	body, err := controlplane.MarshalManifest(&controlplane.Manifest{
		Channel: chanCanary, Generation: 2,
		Objects: []controlplane.ManifestObject{{
			Name: "elsewhere", Kind: controlplane.KindFlags, Connection: otherConnection, Key: "k-elsewhere",
			Format: controlplane.FormatYAML, Checksum: controlplane.ChecksumOf([]byte("x")), Size: 1,
		}},
	})
	require.NoError(t, err)
	rig.fake.Seed(canaryManifestKey, body)

	_, stderr, err := rig.run(t, promoteArgs("--from", chanCanary, "--to", chanStable)...)
	require.NoError(t, err)
	assert.Equal(t, "warning: 1 object(s) belong to other connections and were NOT checked "+
		"(this client reads one bucket): elsewhere\n", stderr)
}

// bootstrapRig is a harness whose target is the bootstrap file: channel stable at manifests/prod/stable.json.
func bootstrapRig(t *testing.T) *harness {
	t.Helper()

	rig := newHarness(t, treeOf(map[string]string{flagsA: checkoutFlags}))
	rig.fake.Bucket = controlBucket
	rig.withFiles(
		map[string]string{bootstrapPath: bootstrapFile, secretKeyPath: canarySecret},
		map[string]string{envKeyID: canaryKeyID},
	)

	return rig
}

// manifestAt returns the channel and generation of the manifest at key, or ok false when there is none.
func (rig *harness) manifestAt(t *testing.T, key string) (string, uint64, bool) {
	t.Helper()

	body, found := rig.fake.Body(key)
	if !found {
		return "", 0, false
	}

	manifest, _, err := controlplane.UnmarshalManifest(body)
	require.NoError(t, err)

	return manifest.Channel, manifest.Generation, true
}

func TestChannelsWithTheBootstrapFile(t *testing.T) {
	t.Parallel()

	const (
		stableKey = "manifests/prod/stable.json"
		prefixKey = "acme/manifests/canary.yaml"
	)

	tests := []struct {
		name        string
		wantStdout  string
		wantKey     string
		wantChannel string
		wantNoKey   string
		args        []string
	}{
		{
			name: "no --channel: the channel and the key of the file", args: []string{srcDir, optConfig, bootstrapPath},
			wantStdout: "to " + stableKey + ", channel stable", wantKey: stableKey, wantChannel: chanStable,
			wantNoKey: "manifests/stable.yaml",
		},
		{
			name:        "--channel of the file keeps its key",
			args:        []string{srcDir, optConfig, bootstrapPath, optChannel, chanStable},
			wantStdout:  "to " + stableKey + ", channel stable",
			wantKey:     stableKey,
			wantChannel: chanStable,
		},
		{
			name:       "another --channel has the default key of that channel",
			args:       []string{srcDir, optConfig, bootstrapPath, optChannel, chanCanary},
			wantStdout: "to manifests/canary.yaml, channel canary", wantKey: "manifests/canary.yaml",
			wantChannel: chanCanary, wantNoKey: stableKey,
		},
		{
			name:       "the prefix is part of the default key of another channel",
			args:       []string{srcDir, optConfig, bootstrapPath, optChannel, chanCanary, optPrefix, "acme"},
			wantStdout: "to " + prefixKey + ", channel canary", wantKey: prefixKey, wantChannel: chanCanary,
		},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := bootstrapRig(t)

			stdout, _, err := rig.run(t, tt.args...)
			require.NoError(t, err)
			assert.Contains(t, stdout, tt.wantStdout)

			channel, generation, found := rig.manifestAt(t, tt.wantKey)
			require.True(t, found)
			assert.Equal(t, tt.wantChannel, channel)
			assert.Equal(t, uint64(1), generation)

			if tt.wantNoKey != "" {
				_, _, found = rig.manifestAt(t, tt.wantNoKey)
				assert.False(t, found, "nothing is written to %s", tt.wantNoKey)
			}
		})
	}
}

func TestPromoteWithTheBootstrapFile(t *testing.T) {
	t.Parallel()

	const stableKey = "manifests/prod/stable.json"

	rig := bootstrapRig(t)

	_, _, err := rig.run(t, srcDir, optConfig, bootstrapPath)
	require.NoError(t, err)

	// canary is created from stable: the source key is the one of the file, the target key the default one
	stdout, _, err := rig.run(t, promoteWord, "--from", chanStable, "--to", chanCanary, "--create-target",
		optConfig, bootstrapPath)
	require.NoError(t, err)
	assert.Contains(t, stdout, "promoted channel stable generation 1 to channel canary: wrote generation 1 (was 0) "+
		"to manifests/canary.yaml")

	// the other way: canary has new content, stable is the target and keeps the key of the file
	rig.trees[srcDir] = treeOf(map[string]string{flagsA: checkoutV2})
	_, _, err = rig.run(t, srcDir, optConfig, bootstrapPath, optChannel, chanCanary)
	require.NoError(t, err)

	stdout, _, err = rig.run(t, promoteWithConfig(chanCanary, chanStable)...)
	require.NoError(t, err)
	assert.Contains(t, stdout, "wrote generation 2 (was 1) to "+stableKey)

	channel, generation, found := rig.manifestAt(t, stableKey)
	require.True(t, found)
	assert.Equal(t, chanStable, channel)
	assert.Equal(t, uint64(2), generation)

	// --channel and --manifest-key are refused with the file as without it
	_, _, err = rig.run(t, append(promoteWithConfig(chanCanary, chanStable), optChannel, chanCanary)...)
	require.Error(t, err)
	assert.Equal(t, helper.ExitFailure, helper.ExitCodeOf(err))
}

func promoteWithConfig(from, to string) []string {
	return []string{promoteWord, "--from", from, "--to", to, optConfig, bootstrapPath}
}

func TestChannelsArePublishedAndRolledBackOnTheirOwn(t *testing.T) {
	t.Parallel()

	rig := promoteRig(t, secondTree())

	rig.trees[srcDir] = sourceTree()
	rig.publishOnce(t, optChannel, chanCanary)

	stdout, _, err := rig.run(t, withTarget(rollbackWord, "--to", "1", optChannel, chanCanary)...)
	require.NoError(t, err)
	assert.Contains(t, stdout, "rolled back to generation 1: wrote generation 3 (was 2) to "+canaryManifestKey+
		", channel canary")

	channel, generation, found := rig.manifestAt(t, canaryManifestKey)
	require.True(t, found)
	assert.Equal(t, chanCanary, channel)
	assert.Equal(t, uint64(3), generation)

	_, generation, _ = rig.manifestAt(t, manifestKey)
	assert.Equal(t, uint64(3), generation, "stable did not move")

	copied, found := rig.fake.Body("manifests/history/canary/3.yaml")
	require.True(t, found)

	live, _ := rig.fake.Body(canaryManifestKey)
	assert.Equal(t, live, copied)
}

func TestPublishRefusesAChannelThatIsNotAKeySegment(t *testing.T) {
	t.Parallel()

	tests := []struct {
		name    string
		channel string
	}{
		{name: "a slash", channel: "a/b"},
		{name: "a backslash", channel: `a\b`},
		{name: "a dot segment", channel: "."},
		{name: "a parent segment", channel: ".."},
	}
	for _, tt := range tests {
		t.Run(tt.name, func(t *testing.T) {
			t.Parallel()

			rig := newHarness(t, sourceTree())

			_, _, err := rig.run(t, withTarget(srcDir, optChannel, tt.channel)...)
			require.Error(t, err)
			assert.Equal(t, helper.ExitInvalid, helper.ExitCodeOf(err))
			assert.Contains(t, err.Error(), "must not contain a slash and must not be a dot segment")
			assert.Empty(t, rig.fake.Keys())
		})
	}
}

func TestPublishRefusesAKeyOfAnotherChannel(t *testing.T) {
	t.Parallel()

	rig := promoteRig(t, secondTree())

	body, _ := rig.fake.Body(canaryManifestKey)
	rig.fake.Seed(manifestKey, body)

	_, _, err := rig.run(t, withTarget(srcDir)...)
	require.Error(t, err)
	assert.Equal(t, helper.ExitInvalid, helper.ExitCodeOf(err))
	assert.Contains(t, err.Error(), manifestKey+` holds channel "canary", want "stable"`)

	after, _ := rig.fake.Body(manifestKey)
	assert.Equal(t, body, after, "the manifest of another channel is not overwritten")
}
